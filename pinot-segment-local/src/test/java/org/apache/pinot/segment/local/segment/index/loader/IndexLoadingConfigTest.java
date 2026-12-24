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
package org.apache.pinot.segment.local.segment.index.loader;

import com.fasterxml.jackson.core.JsonProcessingException;
import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.pinot.segment.spi.ColumnMetadata;
import org.apache.pinot.segment.spi.creator.SegmentVersion;
import org.apache.pinot.segment.spi.index.FieldIndexConfigs;
import org.apache.pinot.segment.spi.index.ForwardIndexConfig;
import org.apache.pinot.segment.spi.index.StandardIndexes;
import org.apache.pinot.segment.spi.index.creator.VectorIndexConfig;
import org.apache.pinot.segment.spi.index.metadata.SegmentMetadataImpl;
import org.apache.pinot.segment.spi.store.SegmentDirectory;
import org.apache.pinot.spi.config.instance.InstanceDataManagerConfig;
import org.apache.pinot.spi.config.table.FieldConfig;
import org.apache.pinot.spi.config.table.StarTreeIndexConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.ComplexFieldSpec;
import org.apache.pinot.spi.data.DimensionFieldSpec;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.utils.JsonUtils;
import org.apache.pinot.spi.utils.ReadMode;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.testng.annotations.Test;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.*;


public class IndexLoadingConfigTest {
  private static final String TABLE_NAME = "table01";

  @Test
  public void testSyncSegmentFlagsFollowServerConfig() {
    // Without a server config nothing is synced.
    IndexLoadingConfig noServerConfig = new IndexLoadingConfig();
    assertFalse(noServerConfig.isSyncSegmentOnLoad());
    assertFalse(noServerConfig.isSyncSegmentOnCommit());

    // With a server config, both flags carry its values, also in a config derived for a tier.
    InstanceDataManagerConfig instanceConfig = mock(InstanceDataManagerConfig.class);
    when(instanceConfig.getConfig()).thenReturn(new PinotConfiguration());
    when(instanceConfig.shouldSyncSegmentOnLoad()).thenReturn(true);
    when(instanceConfig.shouldSyncSegmentOnCommit()).thenReturn(false);
    IndexLoadingConfig serverConfig = new IndexLoadingConfig(instanceConfig, null, null);
    assertTrue(serverConfig.isSyncSegmentOnLoad());
    assertFalse(serverConfig.isSyncSegmentOnCommit());
    assertTrue(serverConfig.withSegmentTier("coldTier").isSyncSegmentOnLoad());
    assertFalse(serverConfig.withSegmentTier("coldTier").isSyncSegmentOnCommit());
  }

  @Test
  public void testMappedSegmentMetadataInstanceSetting() {
    assertFalse(new IndexLoadingConfig().isMappedSegmentMetadataEnabled());
    assertFalse(new IndexLoadingConfig((TableConfig) null, null).isMappedSegmentMetadataEnabled());

    InstanceDataManagerConfig instanceConfig = mock(InstanceDataManagerConfig.class);
    PinotConfiguration config = new PinotConfiguration();
    when(instanceConfig.getConfig()).thenReturn(config);

    IndexLoadingConfig defaultConfig = new IndexLoadingConfig(instanceConfig, null, null);
    assertFalse(defaultConfig.isMappedSegmentMetadataEnabled());
    config.setProperty(IndexLoadingConfig.MAPPED_SEGMENT_METADATA_ENABLED, true);
    IndexLoadingConfig enabled = new IndexLoadingConfig(instanceConfig, null, null);
    assertTrue(enabled.isMappedSegmentMetadataEnabled());
    assertTrue(enabled.withSegmentTier("coldTier").isMappedSegmentMetadataEnabled());
    config.setProperty(IndexLoadingConfig.MAPPED_SEGMENT_METADATA_ENABLED, false);
    IndexLoadingConfig disabled = new IndexLoadingConfig(instanceConfig, null, null);
    assertFalse(disabled.isMappedSegmentMetadataEnabled());
    assertFalse(disabled.withSegmentTier("coldTier").isMappedSegmentMetadataEnabled());
    assertTrue(enabled.isMappedSegmentMetadataEnabled());
  }

  @Test
  public void testReadModePrecedenceAndOverrideIsolation() {
    InstanceDataManagerConfig instanceConfig = mock(InstanceDataManagerConfig.class);
    when(instanceConfig.getReadMode()).thenReturn(ReadMode.heap);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setLoadMode("MMAP").build();

    IndexLoadingConfig base = new IndexLoadingConfig(instanceConfig, tableConfig, null);
    assertEquals(base.getReadMode(), ReadMode.mmap);

    IndexLoadingConfig derived = base.withSegmentTier("coldTier");
    derived.setReadMode(ReadMode.heap);
    assertEquals(derived.getReadMode(), ReadMode.heap);
    assertEquals(base.getReadMode(), ReadMode.mmap);

    assertEquals(new IndexLoadingConfig(instanceConfig, null, null).getReadMode(), ReadMode.heap);
  }

  @Test
  public void testCalculateIndexConfigsWithoutTierOverwrites()
      throws IOException {
    InstanceDataManagerConfig idmCfg = mock(InstanceDataManagerConfig.class);
    when(idmCfg.getConfig()).thenReturn(new PinotConfiguration());
    // Schema has two string columns: col1 and col2.
    Schema schema =
        new Schema.SchemaBuilder().setSchemaName(TABLE_NAME).addSingleValueDimension("col1", FieldSpec.DataType.INT)
            .addSingleValueDimension("col2", FieldSpec.DataType.STRING).build();
    // On the default tier, both are dict-encoded. col1 has inverted index as set in `tableIndexConfig` and col2 has
    // bloom filter as configured with `fieldConfigList`; and there is one ST index built with col1.
    //@formatter:off
    String col2CfgStr = "{"
        + "  \"name\": \"col2\","
        + "  \"indexes\": {"
        + "    \"bloom\": {\"enabled\": \"true\"}"
        + "  }"
        + "}";
    FieldConfig col2Cfg = JsonUtils.stringToObject(col2CfgStr, FieldConfig.class);
    String stIdxCfgStr = "{"
        + "  \"dimensionsSplitOrder\": [\"col1\"],"
        + "  \"functionColumnPairs\": [\"MAX__col1\"],"
        + "  \"maxLeafRecords\": 10"
        + "}";
    //@formatter:on
    StarTreeIndexConfig stIdxCfg = JsonUtils.stringToObject(stIdxCfgStr, StarTreeIndexConfig.class);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setInvertedIndexColumns(List.of("col1"))
        .setStarTreeIndexConfigs(List.of(stIdxCfg))
        .setFieldConfigList(List.of(col2Cfg)).build();
    IndexLoadingConfig ilc = new IndexLoadingConfig(idmCfg, tableConfig, schema);
    // Check index configs for default tier
    assertEquals(ilc.getStarTreeIndexConfigs().size(), 1);
    Map<String, FieldIndexConfigs> allFieldCfgs = ilc.getFieldIndexConfigByColName();
    FieldIndexConfigs fieldCfgs = allFieldCfgs.get("col1");
    assertTrue(fieldCfgs.getConfig(StandardIndexes.inverted()).isEnabled());
    assertFalse(fieldCfgs.getConfig(StandardIndexes.bloomFilter()).isEnabled());
    assertTrue(fieldCfgs.getConfig(StandardIndexes.dictionary()).isEnabled());
    fieldCfgs = allFieldCfgs.get("col2");
    assertFalse(fieldCfgs.getConfig(StandardIndexes.inverted()).isEnabled());
    assertTrue(fieldCfgs.getConfig(StandardIndexes.bloomFilter()).isEnabled());
    assertTrue(fieldCfgs.getConfig(StandardIndexes.dictionary()).isEnabled());
  }

  @Test
  public void testCalculateIndexConfigsWithTierOverwrites()
      throws IOException {
    InstanceDataManagerConfig idmCfg = mock(InstanceDataManagerConfig.class);
    when(idmCfg.getConfig()).thenReturn(new PinotConfiguration());
    // Schema has two string columns: col1 and col2.
    Schema schema =
        new Schema.SchemaBuilder().setSchemaName(TABLE_NAME).addSingleValueDimension("col1", FieldSpec.DataType.INT)
            .addSingleValueDimension("col2", FieldSpec.DataType.STRING).build();
    // On the default tier, both are dict-encoded. col1 has inverted index as set in `tableIndexConfig` and col2 has
    // bloom filter as configured with `fieldConfigList`; and there is one ST index built with col1.
    // On the coldTier, we overwrite col1 to use bloom filter only and col2 to use raw encoding w/o any index.
    //@formatter:off
    String col1CfgStr = "{"
        + "  \"name\": \"col1\","
        + "  \"indexes\": {"
        + "    \"inverted\": {\"enabled\": \"true\"}"
        + "  },"
        + "  \"tierOverwrites\": {"
        + "    \"coldTier\": {"
        + "      \"indexes\": {"
        + "        \"bloom\": {\"enabled\": \"true\"}"
        + "      }"
        + "    }"
        + "  }"
        + "}";
    FieldConfig col1Cfg = JsonUtils.stringToObject(col1CfgStr, FieldConfig.class);
    String col2CfgStr = "{"
        + "  \"name\": \"col2\","
        + "  \"indexes\": {"
        + "    \"bloom\": {\"enabled\": \"true\"}"
        + "  },"
        + "  \"tierOverwrites\": {"
        + "    \"coldTier\": {"
        + "      \"encodingType\": \"RAW\","
        + "      \"indexes\": {}"
        + "    }"
        + "  }"
        + "}";
    FieldConfig col2Cfg = JsonUtils.stringToObject(col2CfgStr, FieldConfig.class);
    String stIdxCfgStr = "{"
        + "  \"dimensionsSplitOrder\": [\"col1\"],"
        + "  \"functionColumnPairs\": [\"MAX__col1\"],"
        + "  \"maxLeafRecords\": 10"
        + "}";
    //@formatter:on
    StarTreeIndexConfig stIdxCfg = JsonUtils.stringToObject(stIdxCfgStr, StarTreeIndexConfig.class);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setStarTreeIndexConfigs(List.of(stIdxCfg))
        .setTierOverwrites(JsonUtils.stringToJsonNode("{\"coldTier\": {\"starTreeIndexConfigs\": []}}"))
        .setFieldConfigList(Arrays.asList(col1Cfg, col2Cfg)).build();
    IndexLoadingConfig base = new IndexLoadingConfig(idmCfg, tableConfig, schema);
    IndexLoadingConfig ilc = base.withSegmentTier("coldTier");
    assertSame(base.withSegmentTier(null), base);
    assertNull(base.getSegmentTier());
    // Check index configs for coldTier
    assertEquals(ilc.getStarTreeIndexConfigs().size(), 0);
    Map<String, FieldIndexConfigs> allFieldCfgs = ilc.getFieldIndexConfigByColName();
    FieldIndexConfigs fieldCfgs = allFieldCfgs.get("col1");
    assertFalse(fieldCfgs.getConfig(StandardIndexes.inverted()).isEnabled());
    assertTrue(fieldCfgs.getConfig(StandardIndexes.bloomFilter()).isEnabled());
    assertTrue(fieldCfgs.getConfig(StandardIndexes.dictionary()).isEnabled());
    fieldCfgs = allFieldCfgs.get("col2");
    assertFalse(fieldCfgs.getConfig(StandardIndexes.inverted()).isEnabled());
    assertFalse(fieldCfgs.getConfig(StandardIndexes.bloomFilter()).isEnabled());
    assertFalse(fieldCfgs.getConfig(StandardIndexes.dictionary()).isEnabled());
    assertEquals(base.getStarTreeIndexConfigs().size(), 1);
    assertTrue(base.getFieldIndexConfig("col1").getConfig(StandardIndexes.inverted()).isEnabled());
    assertTrue(base.getFieldIndexConfig("col2").getConfig(StandardIndexes.dictionary()).isEnabled());
  }

  @Test
  public void testDerivedConfigIsolatesSegmentColumns()
      throws IOException {
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addField(new ComplexFieldSpec("event", DataType.OPEN_STRUCT, true, Map.of())).build();
    FieldConfig fieldConfig = JsonUtils.stringToObject(
        "{\"name\":\"event\",\"indexes\":{\"open_struct\":{}}}", FieldConfig.class);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setFieldConfigList(List.of(fieldConfig)).build();
    IndexLoadingConfig base = new IndexLoadingConfig(tableConfig, schema);
    ColumnMetadata child = mock(ColumnMetadata.class);
    when(child.getFieldSpec()).thenReturn(new DimensionFieldSpec("event$key", DataType.INT, true));
    SegmentMetadataImpl metadata = mock(SegmentMetadataImpl.class);
    when(metadata.getPhysicalColumnNames()).thenReturn(Set.of("event$key"));
    when(metadata.getColumnMetadataFor("event$key")).thenReturn(child);

    IndexLoadingConfig derived = base.withOpenStructChildConfigs(metadata);
    assertNotSame(derived, base);
    assertNotNull(derived.getFieldIndexConfig("event$key"));
    assertNull(base.getFieldIndexConfig("event$key"));

    TableConfig schemaLessTable = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).build();
    IndexLoadingConfig schemaLess = new IndexLoadingConfig(schemaLessTable, null);
    derived = schemaLess.withKnownColumns(Set.of("segmentColumn"));
    assertNotNull(derived.getFieldIndexConfig("segmentColumn"));
    assertNull(schemaLess.getFieldIndexConfig("segmentColumn"));
  }

  @Test
  public void testTierCopiesShareResolvedIndexConfigs()
      throws IOException {
    InstanceDataManagerConfig idmCfg = mock(InstanceDataManagerConfig.class);
    when(idmCfg.getConfig()).thenReturn(new PinotConfiguration());
    IndexLoadingConfig base = new IndexLoadingConfig(idmCfg, tierTableConfig(), singleColumnSchema());

    // Copies to the same tier resolve the tier once and share the result
    IndexLoadingConfig first = base.copyWithSegmentTier("preprocessed");
    IndexLoadingConfig second = base.copyWithSegmentTier("preprocessed");
    assertNotSame(second, first);
    assertFalse(first.isSkipSegmentPreprocess());
    assertFalse(second.isSkipSegmentPreprocess());
    assertSame(second.getFieldIndexConfig("col1"), first.getFieldIndexConfig("col1"));

    // A copy to another tier resolves its own
    IndexLoadingConfig other = base.copyWithSegmentTier("otherTier");
    assertTrue(other.isSkipSegmentPreprocess());
    assertNotSame(other.getFieldIndexConfig("col1"), first.getFieldIndexConfig("col1"));
    assertTrue(base.isSkipSegmentPreprocess());

    // A copy whose tier is changed afterwards resolves for its new tier, not the one it was copied with
    IndexLoadingConfig moved = base.copyWithSegmentTier("preprocessed");
    moved.setSegmentTier(null);
    assertTrue(moved.isSkipSegmentPreprocess());
    moved.setSegmentTier("preprocessed");
    assertFalse(moved.isSkipSegmentPreprocess());

    // A copy with more known columns still resolves correctly
    IndexLoadingConfig withColumns = base.copyWithSegmentTier("preprocessed");
    withColumns.addKnownColumns(Set.of("col1"));
    assertFalse(withColumns.isSkipSegmentPreprocess());

    // A tier copy of an unmodified tier copy shares with the same copies
    IndexLoadingConfig copyOfCopy = base.copyWithSegmentTier("otherTier").copyWithSegmentTier("preprocessed");
    assertSame(copyOfCopy.getFieldIndexConfig("col1"), first.getFieldIndexConfig("col1"));
  }

  @Test
  public void testTierCopiesFollowChangedForwardIndexDefaults()
      throws IOException {
    InstanceDataManagerConfig idmCfg = mock(InstanceDataManagerConfig.class);
    when(idmCfg.getConfig()).thenReturn(new PinotConfiguration());
    IndexLoadingConfig base = new IndexLoadingConfig(idmCfg, tierTableConfig(), singleColumnSchema());
    int writerVersion = ForwardIndexConfig.getDefaultRawWriterVersion();
    assertEquals(forwardConfig(base.copyWithSegmentTier("preprocessed")).getRawIndexWriterVersion(), writerVersion);
    try {
      // A runtime change of a default the resolved forward index configs capture must reach later tier copies
      ForwardIndexConfig.setDefaultRawIndexWriterVersion(writerVersion + 1);
      assertEquals(forwardConfig(base.copyWithSegmentTier("preprocessed")).getRawIndexWriterVersion(),
          writerVersion + 1);
    } finally {
      ForwardIndexConfig.setDefaultRawIndexWriterVersion(writerVersion);
    }
    assertEquals(forwardConfig(base.copyWithSegmentTier("preprocessed")).getRawIndexWriterVersion(), writerVersion);
  }

  /// Staging packed vector indexes for a remote copy is a segment-local override: it must not reach the state that
  /// other copies to the same tier share.
  @Test
  public void testStagedVectorIndexesStayOutOfSharedTierState() {
    VectorIndexConfig vectorConfig = new VectorIndexConfig(false, "HNSW", 4, 1,
        VectorIndexConfig.VectorDistanceFunction.EUCLIDEAN, Map.of(VectorIndexConfig.STORE_IN_SEGMENT_FILE, "false"));
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setFieldConfigList(List.of(new FieldConfig.Builder("vec").withEncodingType(FieldConfig.EncodingType.RAW)
            .withIndexes(JsonUtils.objectToJsonNode(Map.of("vector", vectorConfig))).build()))
        .build();
    Schema schema =
        new Schema.SchemaBuilder().setSchemaName(TABLE_NAME).addMultiValueDimension("vec", DataType.FLOAT).build();
    IndexLoadingConfig base = new IndexLoadingConfig(tableConfig, schema);

    // A v3 segment served from a remote directory, with a packed vector index
    SegmentMetadataImpl metadata = mock(SegmentMetadataImpl.class);
    when(metadata.getVersion()).thenReturn(SegmentVersion.v3);
    SegmentDirectory remote = mock(SegmentDirectory.class);
    when(remote.getSegmentMetadata()).thenReturn(metadata);
    when(remote.getColumnsWithIndex(StandardIndexes.vector())).thenReturn(Set.of("vec"));

    IndexLoadingConfig first = base.copyWithSegmentTier("remote");
    IndexLoadingConfig staged = first.withStagedVectorIndexes(remote, "remote");
    assertNotSame(staged, first);
    assertTrue(vectorConfig(staged).isStoreInSegmentFile());
    assertFalse(vectorConfig(first).isStoreInSegmentFile());

    IndexLoadingConfig second = base.copyWithSegmentTier("remote");
    assertFalse(vectorConfig(second).isStoreInSegmentFile());
    assertSame(second.getFieldIndexConfig("vec"), first.getFieldIndexConfig("vec"));
  }

  private static VectorIndexConfig vectorConfig(IndexLoadingConfig config) {
    return config.getFieldIndexConfig("vec").getConfig(StandardIndexes.vector());
  }

  private static ForwardIndexConfig forwardConfig(IndexLoadingConfig config) {
    return config.getFieldIndexConfig("col1").getConfig(StandardIndexes.forward());
  }

  private static Schema singleColumnSchema() {
    return new Schema.SchemaBuilder().setSchemaName(TABLE_NAME).addSingleValueDimension("col1", DataType.INT).build();
  }

  /// Table-level skipSegmentPreprocess=true, overridden to false on the "preprocessed" tier.
  private static TableConfig tierTableConfig()
      throws IOException {
    return new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setSkipSegmentPreprocess(true)
        .setTierOverwrites(JsonUtils.stringToJsonNode("{\"preprocessed\": {\"skipSegmentPreprocess\": false}}"))
        .build();
  }

  @Test
  public void testSchemaLessTierCopiesDoNotShareResolvedIndexConfigs() {
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).build();
    IndexLoadingConfig base = new IndexLoadingConfig(tableConfig, null);
    base.addKnownColumns(Set.of("a"));
    // Without a schema the resolved configs depend on the known columns, which the source can gain after a copy
    IndexLoadingConfig first = base.copyWithSegmentTier("tier");
    assertNotNull(first.getFieldIndexConfig("a"));
    assertNull(first.getFieldIndexConfig("b"));
    base.addKnownColumns(Set.of("b"));
    IndexLoadingConfig second = base.copyWithSegmentTier("tier");
    assertNotNull(second.getFieldIndexConfig("a"));
    assertNotNull(second.getFieldIndexConfig("b"));
  }

  @Test
  public void testSkipSegmentPreprocessRespectsTierOverwrites()
      throws IOException {
    InstanceDataManagerConfig idmCfg = mock(InstanceDataManagerConfig.class);
    when(idmCfg.getConfig()).thenReturn(new PinotConfiguration());
    Schema schema =
        new Schema.SchemaBuilder().setSchemaName(TABLE_NAME).addSingleValueDimension("col1", FieldSpec.DataType.INT)
            .build();
    // Table-level skipSegmentPreprocess=true; override to false on "preprocessed" tier.
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setSkipSegmentPreprocess(true)
        .setTierOverwrites(JsonUtils.stringToJsonNode("{\"preprocessed\": {\"skipSegmentPreprocess\": false}}"))
        .build();

    IndexLoadingConfig ilc = new IndexLoadingConfig(idmCfg, tableConfig, schema);
    // Default tier: no override applied, table-level value flows through.
    assertTrue(ilc.isSkipSegmentPreprocess());

    // Unknown tier: no override for it, still falls back to table-level value.
    ilc.setSegmentTier("someOtherTier");
    assertTrue(ilc.isSkipSegmentPreprocess());

    // "preprocessed" tier: override kicks in and flips the flag.
    ilc.setSegmentTier("preprocessed");
    assertFalse(ilc.isSkipSegmentPreprocess());

    // Switching back to a tier without an override: table-level value again.
    ilc.setSegmentTier(null);
    assertTrue(ilc.isSkipSegmentPreprocess());
  }

  @Test
  public void testCalculateForwardIndexConfig()
      throws JsonProcessingException {
    // Check default settings
    //@formatter:off
    String col1CfgStr = "{"
        + "  \"name\": \"col1\","
        + "  \"encodingType\": \"RAW\","
        + "  \"indexes\": {"
        + "    \"forward\": {}"
        + "  }"
        + "}";
    //@formatter:on
    FieldConfig col1Cfg = JsonUtils.stringToObject(col1CfgStr, FieldConfig.class);
    TableConfig tableConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).setFieldConfigList(List.of(col1Cfg)).build();
    Schema schema =
        new Schema.SchemaBuilder().setSchemaName(TABLE_NAME).addSingleValueDimension("col1", FieldSpec.DataType.INT)
            .build();
    IndexLoadingConfig indexLoadingConfig = new IndexLoadingConfig(tableConfig, schema);
    FieldIndexConfigs indexConfigs = indexLoadingConfig.getFieldIndexConfig("col1");
    assertNotNull(indexConfigs);
    ForwardIndexConfig forwardIndexConfig = indexConfigs.getConfig(StandardIndexes.forward());
    assertTrue(forwardIndexConfig.isEnabled());
    assertEquals(forwardIndexConfig.getEncodingType(), FieldConfig.EncodingType.RAW);
    assertNull(forwardIndexConfig.getCompressionCodec());
    assertFalse(forwardIndexConfig.isDeriveNumDocsPerChunk());
    assertEquals(forwardIndexConfig.getRawIndexWriterVersion(), ForwardIndexConfig.getDefaultRawWriterVersion());
    assertEquals(forwardIndexConfig.getTargetMaxChunkSize(), ForwardIndexConfig.getDefaultTargetMaxChunkSize());
    assertEquals(forwardIndexConfig.getTargetDocsPerChunk(), ForwardIndexConfig.getDefaultTargetDocsPerChunk());

    // Check custom settings
    //@formatter:off
    col1CfgStr = "{"
        + "  \"name\": \"col1\","
        + "  \"encodingType\": \"RAW\","
        + "  \"indexes\": {"
        + "    \"forward\": {"
        + "      \"compressionCodec\": \"SNAPPY\","
        + "      \"deriveNumDocsPerChunk\": true,"
        + "      \"rawIndexWriterVersion\": 4,"
        + "      \"targetMaxChunkSize\": \"100K\","
        + "      \"targetDocsPerChunk\": 100"
        + "    }"
        + "  }"
        + "}";
    //@formatter:on
    col1Cfg = JsonUtils.stringToObject(col1CfgStr, FieldConfig.class);
    tableConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).setFieldConfigList(List.of(col1Cfg)).build();
    schema =
        new Schema.SchemaBuilder().setSchemaName(TABLE_NAME).addSingleValueDimension("col1", FieldSpec.DataType.INT)
            .build();
    indexLoadingConfig = new IndexLoadingConfig(tableConfig, schema);
    indexConfigs = indexLoadingConfig.getFieldIndexConfig("col1");
    assertNotNull(indexConfigs);
    forwardIndexConfig = indexConfigs.getConfig(StandardIndexes.forward());
    assertTrue(forwardIndexConfig.isEnabled());
    assertEquals(forwardIndexConfig.getEncodingType(), FieldConfig.EncodingType.RAW);
    assertEquals(forwardIndexConfig.getCompressionCodec(), FieldConfig.CompressionCodec.SNAPPY);
    assertTrue(forwardIndexConfig.isDeriveNumDocsPerChunk());
    assertEquals(forwardIndexConfig.getRawIndexWriterVersion(), 4);
    assertEquals(forwardIndexConfig.getTargetMaxChunkSize(), "100K");
    assertEquals(forwardIndexConfig.getTargetDocsPerChunk(), 100);

    // Check disabled settings
    //@formatter:off
    col1CfgStr = "{"
        + "  \"name\": \"col1\","
        + "  \"encodingType\": \"RAW\","
        + "  \"indexes\": {"
        + "    \"forward\": {"
        + "      \"disabled\": true"
        + "    }"
        + "  }"
        + "}";
    //@formatter:on
    col1Cfg = JsonUtils.stringToObject(col1CfgStr, FieldConfig.class);
    tableConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).setFieldConfigList(List.of(col1Cfg)).build();
    indexLoadingConfig = new IndexLoadingConfig(tableConfig, schema);
    indexConfigs = indexLoadingConfig.getFieldIndexConfig("col1");
    assertNotNull(indexConfigs);
    forwardIndexConfig = indexConfigs.getConfig(StandardIndexes.forward());
    assertFalse(forwardIndexConfig.isEnabled());
    assertNull(forwardIndexConfig.getCompressionCodec());
    assertFalse(forwardIndexConfig.isDeriveNumDocsPerChunk());
    assertEquals(forwardIndexConfig.getRawIndexWriterVersion(), ForwardIndexConfig.getDefaultRawWriterVersion());
    assertEquals(forwardIndexConfig.getTargetMaxChunkSize(), ForwardIndexConfig.getDefaultTargetMaxChunkSize());
    assertEquals(forwardIndexConfig.getTargetDocsPerChunk(), ForwardIndexConfig.getDefaultTargetDocsPerChunk());
  }
}
