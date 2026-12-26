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
package org.apache.pinot.controller.helix.core.lineage;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.apache.pinot.common.lineage.LineageEntry;
import org.apache.pinot.common.lineage.LineageEntryState;
import org.apache.pinot.common.lineage.SegmentLineage;
import org.apache.pinot.common.lineage.SegmentLineageUtils;
import org.apache.pinot.controller.ControllerConf;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.config.table.ingestion.BatchIngestionConfig;
import org.apache.pinot.spi.config.table.ingestion.IngestionConfig;
import org.apache.pinot.spi.utils.JsonUtils;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.mockito.Mockito;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;


public class DefaultLineageManagerTest {
  private DefaultLineageManager _lineageManager;

  @BeforeMethod
  public void setUp() {
    _lineageManager = new DefaultLineageManager(Mockito.mock(ControllerConf.class));
  }

  private TableConfigBuilder refreshTableBuilder() {
    IngestionConfig ingestionConfig = new IngestionConfig();
    ingestionConfig.setBatchIngestionConfig(new BatchIngestionConfig(null, "REFRESH", "DAILY", false));
    return new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable_OFFLINE")
        .setIngestionConfig(ingestionConfig);
  }

  private TableConfigBuilder appendTableBuilder() {
    IngestionConfig ingestionConfig = new IngestionConfig();
    ingestionConfig.setBatchIngestionConfig(new BatchIngestionConfig(null, "APPEND", "DAILY", false));
    return new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable_OFFLINE")
        .setIngestionConfig(ingestionConfig);
  }

  // ---------------------------------------------------------------------------
  // JSON round-trip: verify field names deserialize correctly
  // ---------------------------------------------------------------------------

  @Test
  public void testNewFieldsRoundTripSerialization()
      throws Exception {
    TableConfig original = refreshTableBuilder()
        .setReplacedSegmentsRetentionPeriod("2d")
        .setLineageEntryCleanupRetentionPeriod("12h")
        .build();

    String json = JsonUtils.objectToString(original);
    TableConfig deserialized = JsonUtils.stringToObject(json, TableConfig.class);

    assertEquals(deserialized.getValidationConfig().getReplacedSegmentsRetentionPeriod(), "2d");
    assertEquals(deserialized.getValidationConfig().getLineageEntryCleanupRetentionPeriod(), "12h");
  }

  @Test
  public void testNewFieldsDefaultToNullWhenAbsent()
      throws Exception {
    TableConfig original = refreshTableBuilder().build();

    String json = JsonUtils.objectToString(original);
    TableConfig deserialized = JsonUtils.stringToObject(json, TableConfig.class);

    assertNull(deserialized.getValidationConfig().getReplacedSegmentsRetentionPeriod());
    assertNull(deserialized.getValidationConfig().getLineageEntryCleanupRetentionPeriod());
  }

  // ---------------------------------------------------------------------------
  // shouldDeleteReplacedSegments / COMPLETED lineage
  // ---------------------------------------------------------------------------

  @Test
  public void testRefreshTableDefaultRetentionDoesNotDeleteRecentlyCompletedLineage() {
    // REFRESH table with default 1-day retention: lineage just completed → segments must NOT be deleted
    TableConfig tableConfig = refreshTableBuilder().build();

    String entryId = UUID.randomUUID().toString();
    long recentTimestamp = System.currentTimeMillis();
    SegmentLineage lineage = new SegmentLineage("testTable_OFFLINE");
    lineage.addLineageEntry(entryId,
        new LineageEntry(Arrays.asList("src1"), Arrays.asList("dst1"), LineageEntryState.COMPLETED, recentTimestamp));

    List<String> segmentsToDelete = new ArrayList<>();
    _lineageManager.updateLineageForRetention(tableConfig, lineage, Arrays.asList("src1", "dst1"), segmentsToDelete,
        new HashSet<>());

    assertFalse(segmentsToDelete.contains("src1"),
        "Source segment must not be deleted within the default 1-day replaced-segments retention");
  }

  @Test
  public void testRefreshTableDefaultRetentionDeletesOldCompletedLineage() {
    // REFRESH table with default 1-day retention: lineage completed >1 day ago → segments MUST be deleted
    TableConfig tableConfig = refreshTableBuilder().build();

    String entryId = UUID.randomUUID().toString();
    long oldTimestamp = System.currentTimeMillis() - 2 * 24 * 60 * 60 * 1000L; // 2 days ago
    SegmentLineage lineage = new SegmentLineage("testTable_OFFLINE");
    lineage.addLineageEntry(entryId,
        new LineageEntry(Arrays.asList("src1"), Arrays.asList("dst1"), LineageEntryState.COMPLETED, oldTimestamp));

    List<String> segmentsToDelete = new ArrayList<>();
    _lineageManager.updateLineageForRetention(tableConfig, lineage, Arrays.asList("src1", "dst1"), segmentsToDelete,
        new HashSet<>());

    assertTrue(segmentsToDelete.contains("src1"),
        "Source segment must be deleted after the default 1-day replaced-segments retention has elapsed");
  }

  @Test
  public void testRefreshTableZeroRetentionDeletesImmediately() {
    // REFRESH table with replacedSegmentsRetentionPeriod="0d" → delete immediately after COMPLETED
    TableConfig tableConfig = refreshTableBuilder().setReplacedSegmentsRetentionPeriod("0d").build();

    String entryId = UUID.randomUUID().toString();
    long recentTimestamp = System.currentTimeMillis() - 1; // 1ms in the past to satisfy strict < with 0 retention
    SegmentLineage lineage = new SegmentLineage("testTable_OFFLINE");
    lineage.addLineageEntry(entryId,
        new LineageEntry(Arrays.asList("src1"), Arrays.asList("dst1"), LineageEntryState.COMPLETED, recentTimestamp));

    List<String> segmentsToDelete = new ArrayList<>();
    _lineageManager.updateLineageForRetention(tableConfig, lineage, Arrays.asList("src1", "dst1"), segmentsToDelete,
        new HashSet<>());

    assertTrue(segmentsToDelete.contains("src1"),
        "Source segment must be deleted immediately when replacedSegmentsRetentionPeriod is 0d");
  }

  @Test
  public void testAppendTableHonorsReplacedSegmentsRetentionPeriod() {
    // APPEND table with a non-zero replacedSegmentsRetentionPeriod must defer deletion until the
    // retention window elapses — same semantics as REFRESH. This pins the symmetric behavior after
    // the REFRESH-only gate in shouldDeleteReplacedSegments was removed: any replacement protocol
    // (REFRESH snapshot replace, APPEND minion replace, segment-group merge) gets the same
    // configurable grace window for its replaced segments.
    TableConfig tableConfig = appendTableBuilder().setReplacedSegmentsRetentionPeriod("7d").build();

    String recentEntryId = UUID.randomUUID().toString();
    long recentTimestamp = System.currentTimeMillis();
    String oldEntryId = UUID.randomUUID().toString();
    long oldTimestamp = System.currentTimeMillis() - 8 * 24 * 60 * 60 * 1000L; // 8 days ago > 7d retention

    SegmentLineage lineage = new SegmentLineage("testTable_OFFLINE");
    lineage.addLineageEntry(recentEntryId,
        new LineageEntry(Arrays.asList("recent_src"), Arrays.asList("recent_dst"), LineageEntryState.COMPLETED,
            recentTimestamp));
    lineage.addLineageEntry(oldEntryId,
        new LineageEntry(Arrays.asList("old_src"), Arrays.asList("old_dst"), LineageEntryState.COMPLETED,
            oldTimestamp));

    List<String> segmentsToDelete = new ArrayList<>();
    _lineageManager.updateLineageForRetention(tableConfig, lineage,
        Arrays.asList("recent_src", "recent_dst", "old_src", "old_dst"), segmentsToDelete, new HashSet<>());

    assertFalse(segmentsToDelete.contains("recent_src"),
        "APPEND table source segments must be retained within the configured retention window");
    assertTrue(segmentsToDelete.contains("old_src"),
        "APPEND table source segments must be deleted once the configured retention window has elapsed");
  }

  @Test
  public void testAppendTableDefaultRetentionDeletesAfterFourHours() {
    // APPEND table with no configured replacedSegmentsRetentionPeriod falls back to the 4-hour default:
    // a lineage entry completed 5 hours ago is past the window and its source segments MUST be deleted.
    TableConfig tableConfig = appendTableBuilder().build();

    String entryId = UUID.randomUUID().toString();
    long fiveHoursAgo = System.currentTimeMillis() - 5 * 60 * 60 * 1000L;
    SegmentLineage lineage = new SegmentLineage("testTable_OFFLINE");
    lineage.addLineageEntry(entryId,
        new LineageEntry(Arrays.asList("src1"), Arrays.asList("dst1"), LineageEntryState.COMPLETED, fiveHoursAgo));

    List<String> segmentsToDelete = new ArrayList<>();
    _lineageManager.updateLineageForRetention(tableConfig, lineage, Arrays.asList("src1", "dst1"), segmentsToDelete,
        new HashSet<>());

    assertTrue(segmentsToDelete.contains("src1"),
        "APPEND table source segments must be deleted once the default 4-hour retention has elapsed");
  }

  @Test
  public void testAppendTableDefaultRetentionRetainsWithinFourHours() {
    // APPEND table with no configured replacedSegmentsRetentionPeriod falls back to the 4-hour default:
    // a lineage entry completed 1 hour ago is within the window and its source segments must be retained.
    TableConfig tableConfig = appendTableBuilder().build();

    String entryId = UUID.randomUUID().toString();
    long oneHourAgo = System.currentTimeMillis() - 60 * 60 * 1000L;
    SegmentLineage lineage = new SegmentLineage("testTable_OFFLINE");
    lineage.addLineageEntry(entryId,
        new LineageEntry(Arrays.asList("src1"), Arrays.asList("dst1"), LineageEntryState.COMPLETED, oneHourAgo));

    List<String> segmentsToDelete = new ArrayList<>();
    _lineageManager.updateLineageForRetention(tableConfig, lineage, Arrays.asList("src1", "dst1"), segmentsToDelete,
        new HashSet<>());

    assertFalse(segmentsToDelete.contains("src1"),
        "APPEND table source segments must be retained within the default 4-hour retention window");
  }

  @Test
  public void testRefreshTableDefaultRetentionRetainsBeyondFourHours() {
    // A REFRESH table's default retention (24 hours) is longer than an APPEND table's (4 hours): a lineage
    // entry completed 5 hours ago is retained on REFRESH while it would be deleted on APPEND (see
    // testAppendTableDefaultRetentionDeletesAfterFourHours). This pins the per-ingestion-type default divergence.
    TableConfig tableConfig = refreshTableBuilder().build();

    String entryId = UUID.randomUUID().toString();
    long fiveHoursAgo = System.currentTimeMillis() - 5 * 60 * 60 * 1000L;
    SegmentLineage lineage = new SegmentLineage("testTable_OFFLINE");
    lineage.addLineageEntry(entryId,
        new LineageEntry(Arrays.asList("src1"), Arrays.asList("dst1"), LineageEntryState.COMPLETED, fiveHoursAgo));

    List<String> segmentsToDelete = new ArrayList<>();
    _lineageManager.updateLineageForRetention(tableConfig, lineage, Arrays.asList("src1", "dst1"), segmentsToDelete,
        new HashSet<>());

    assertFalse(segmentsToDelete.contains("src1"),
        "REFRESH table source segments must be retained within the default 24-hour retention window");
  }

  // ---------------------------------------------------------------------------
  // lineageEntryCleanupRetentionPeriod / IN_PROGRESS lineage
  // ---------------------------------------------------------------------------

  @Test
  public void testDefaultRetentionDoesNotCleanupRecentInProgressLineage() {
    // Default 1-day cleanup retention: IN_PROGRESS entry created recently → must NOT be cleaned up
    TableConfig tableConfig = refreshTableBuilder().build();

    String entryId = UUID.randomUUID().toString();
    long recentTimestamp = System.currentTimeMillis();
    SegmentLineage lineage = new SegmentLineage("testTable_OFFLINE");
    lineage.addLineageEntry(entryId,
        new LineageEntry(List.of(), Arrays.asList("dst1"), LineageEntryState.IN_PROGRESS,
            recentTimestamp));

    List<String> segmentsToDelete = new ArrayList<>();
    _lineageManager.updateLineageForRetention(tableConfig, lineage, Arrays.asList("dst1"), segmentsToDelete,
        new HashSet<>());

    assertFalse(segmentsToDelete.contains("dst1"),
        "Destination segment must not be deleted for a recent IN_PROGRESS lineage entry with default retention");
  }

  @Test
  public void testDefaultRetentionCleansUpOldInProgressLineage() {
    // Default 1-day cleanup retention: IN_PROGRESS entry >1 day old → destination segments MUST be deleted
    TableConfig tableConfig = refreshTableBuilder().build();

    String entryId = UUID.randomUUID().toString();
    long oldTimestamp = System.currentTimeMillis() - 2 * 24 * 60 * 60 * 1000L; // 2 days ago
    SegmentLineage lineage = new SegmentLineage("testTable_OFFLINE");
    lineage.addLineageEntry(entryId,
        new LineageEntry(List.of(), Arrays.asList("dst1"), LineageEntryState.IN_PROGRESS, oldTimestamp));

    List<String> segmentsToDelete = new ArrayList<>();
    _lineageManager.updateLineageForRetention(tableConfig, lineage, Arrays.asList("dst1"), segmentsToDelete,
        new HashSet<>());

    assertTrue(segmentsToDelete.contains("dst1"),
        "Destination segment must be deleted for an old IN_PROGRESS lineage entry with default retention");
  }

  @Test
  public void testZeroLineageCleanupRetentionCleansUpImmediately() {
    // lineageEntryCleanupRetentionPeriod="0d" → IN_PROGRESS entry created just before now is cleaned up
    TableConfig tableConfig = refreshTableBuilder().setLineageEntryCleanupRetentionPeriod("0d").build();

    String entryId = UUID.randomUUID().toString();
    long recentTimestamp = System.currentTimeMillis() - 1; // 1ms in the past to satisfy strict < with 0 retention
    SegmentLineage lineage = new SegmentLineage("testTable_OFFLINE");
    lineage.addLineageEntry(entryId,
        new LineageEntry(List.of(), Arrays.asList("dst1"), LineageEntryState.IN_PROGRESS,
            recentTimestamp));

    List<String> segmentsToDelete = new ArrayList<>();
    _lineageManager.updateLineageForRetention(tableConfig, lineage, Arrays.asList("dst1"), segmentsToDelete,
        new HashSet<>());

    assertTrue(segmentsToDelete.contains("dst1"),
        "Destination segment must be deleted immediately when lineageEntryCleanupRetentionPeriod is 0d");
  }

  @Test
  public void testDefaultRetentionDoesNotCleanupRecentRevertedLineage() {
    TableConfig tableConfig = refreshTableBuilder().build();

    String entryId = UUID.randomUUID().toString();
    SegmentLineage lineage = new SegmentLineage("testTable_OFFLINE");
    lineage.addLineageEntry(entryId,
        new LineageEntry(List.of("src1"), List.of("dst1"), LineageEntryState.REVERTED,
            System.currentTimeMillis()));

    List<String> segmentsToDelete = new ArrayList<>();
    _lineageManager.updateLineageForRetention(tableConfig, lineage, List.of("src1", "dst1"), segmentsToDelete,
        new HashSet<>());

    assertFalse(segmentsToDelete.contains("dst1"),
        "Destination segment must not be deleted for a recent REVERTED lineage entry with default retention");
    assertTrue(lineage.getLineageEntries().containsKey(entryId),
        "Recent REVERTED lineage entry must remain until the cleanup retention period elapses");
  }

  @Test
  public void testDefaultRetentionCleansUpOldRevertedLineage() {
    TableConfig tableConfig = refreshTableBuilder().build();

    String entryId = UUID.randomUUID().toString();
    SegmentLineage lineage = new SegmentLineage("testTable_OFFLINE");
    lineage.addLineageEntry(entryId,
        new LineageEntry(List.of("src1"), List.of("dst1"), LineageEntryState.REVERTED,
            System.currentTimeMillis() - 2 * 24 * 60 * 60 * 1000L));

    List<String> segmentsToDelete = new ArrayList<>();
    _lineageManager.updateLineageForRetention(tableConfig, lineage, List.of("src1", "dst1"), segmentsToDelete,
        new HashSet<>());

    assertTrue(segmentsToDelete.contains("dst1"),
        "Destination segment must be deleted for a REVERTED lineage entry after default retention elapses");
    assertTrue(lineage.getLineageEntries().containsKey(entryId),
        "REVERTED lineage entry must remain until its live destination segment has been deleted");
  }

  @Test
  public void testZeroLineageCleanupRetentionCleansUpRevertedImmediately() {
    TableConfig tableConfig = refreshTableBuilder().setLineageEntryCleanupRetentionPeriod("0s").build();

    String entryId = UUID.randomUUID().toString();
    SegmentLineage lineage = new SegmentLineage("testTable_OFFLINE");
    lineage.addLineageEntry(entryId,
        new LineageEntry(List.of("src1"), List.of("dst1"), LineageEntryState.REVERTED,
            System.currentTimeMillis() - 1));

    List<String> segmentsToDelete = new ArrayList<>();
    _lineageManager.updateLineageForRetention(tableConfig, lineage, List.of("src1", "dst1"), segmentsToDelete,
        new HashSet<>());

    assertTrue(segmentsToDelete.contains("dst1"),
        "Destination segment must be deleted immediately for REVERTED lineage when cleanup retention is 0s");
  }

  @Test
  public void testRevertedCleanupDoesNotDeleteCompletedDestinationRegardlessOfEntryOrder() {
    TableConfig tableConfig = refreshTableBuilder().setLineageEntryCleanupRetentionPeriod("0s").build();
    LineageEntry revertedEntry = new LineageEntry(List.of("src1"), List.of("dst1"), LineageEntryState.REVERTED,
        System.currentTimeMillis() - 1);
    LineageEntry completedEntry = new LineageEntry(List.of("src1"), List.of("dst1"), LineageEntryState.COMPLETED,
        System.currentTimeMillis());

    for (boolean completedFirst : List.of(false, true)) {
      Map<String, LineageEntry> entries = new LinkedHashMap<>();
      if (completedFirst) {
        entries.put("completed", completedEntry);
        entries.put("reverted", revertedEntry);
      } else {
        entries.put("reverted", revertedEntry);
        entries.put("completed", completedEntry);
      }
      SegmentLineage lineage = new SegmentLineage("testTable_OFFLINE", entries, null);
      List<String> segmentsToDelete = new ArrayList<>();

      _lineageManager.updateLineageForRetention(tableConfig, lineage, List.of("src1", "dst1"), segmentsToDelete,
          new HashSet<>());

      assertFalse(segmentsToDelete.contains("dst1"),
          "A live destination referenced by a COMPLETED lineage entry must not be deleted by REVERTED cleanup");
      assertFalse(lineage.getLineageEntries().containsKey("reverted"),
          "Expired REVERTED entry must be removed after its shared destination is protected");
      assertTrue(lineage.getLineageEntries().containsKey("completed"));
    }
  }

  @Test
  public void testRecentRevertedSharedDestinationDoesNotMaskCompletedRoutingAcrossPasses() {
    TableConfig tableConfig = appendTableBuilder().build();
    long now = System.currentTimeMillis();
    SegmentLineage lineage = new SegmentLineage("testTable_OFFLINE");
    lineage.addLineageEntry("reverted",
        new LineageEntry(List.of("src1"), List.of("dst1"), LineageEntryState.REVERTED, now));
    lineage.addLineageEntry("completed",
        new LineageEntry(List.of("src1"), List.of("dst1"), LineageEntryState.COMPLETED,
            now - 5 * 60 * 60 * 1000L));

    List<String> firstDeletes = new ArrayList<>();
    _lineageManager.updateLineageForRetention(tableConfig, lineage, List.of("src1", "dst1"), firstDeletes, Set.of());
    assertFalse(lineage.getLineageEntries().containsKey("reverted"));
    assertEquals(firstDeletes, List.of("src1"));
    Set<String> routed = new HashSet<>(List.of("src1", "dst1"));
    SegmentLineageUtils.filterSegmentsBasedOnLineageInPlace(routed, lineage);
    assertEquals(routed, Set.of("dst1"));

    List<String> secondDeletes = new ArrayList<>();
    _lineageManager.updateLineageForRetention(tableConfig, lineage, List.of("dst1"), secondDeletes, Set.of());
    assertFalse(lineage.getLineageEntries().containsKey("completed"));
    assertTrue(secondDeletes.isEmpty());
    routed = new HashSet<>(List.of("dst1"));
    SegmentLineageUtils.filterSegmentsBasedOnLineageInPlace(routed, lineage);
    assertEquals(routed, Set.of("dst1"));
  }

  @Test
  public void testRecentRevertedEntryRetainsOnlyUnsharedDestinations() {
    TableConfig tableConfig = refreshTableBuilder().build();
    SegmentLineage lineage = new SegmentLineage("testTable_OFFLINE");
    lineage.addLineageEntry("reverted",
        new LineageEntry(List.of("src1"), List.of("live", "orphan"), LineageEntryState.REVERTED,
            System.currentTimeMillis()));
    lineage.addLineageEntry("completed",
        new LineageEntry(List.of("src1"), List.of("live"), LineageEntryState.COMPLETED,
            System.currentTimeMillis()));

    List<String> segmentsToDelete = new ArrayList<>();
    _lineageManager.updateLineageForRetention(tableConfig, lineage, List.of("src1", "live", "orphan"),
        segmentsToDelete, Set.of());
    assertEquals(lineage.getLineageEntry("reverted").getSegmentsTo(), List.of("orphan"));
    assertTrue(segmentsToDelete.isEmpty());
    Set<String> routed = new HashSet<>(List.of("src1", "live", "orphan"));
    SegmentLineageUtils.filterSegmentsBasedOnLineageInPlace(routed, lineage);
    assertEquals(routed, Set.of("live"));
  }

  @Test
  public void testCompletingReplacementImmediatelyRetiresSharedRevertedDestination() {
    TableConfig tableConfig = refreshTableBuilder().build();
    SegmentLineage lineage = new SegmentLineage("testTable_OFFLINE");
    long now = System.currentTimeMillis();
    lineage.addLineageEntry("reverted",
        new LineageEntry(List.of("src1"), List.of("live", "orphan"), LineageEntryState.REVERTED, now));
    lineage.addLineageEntry("completed",
        new LineageEntry(List.of("src1"), List.of("live"), LineageEntryState.COMPLETED, now));

    _lineageManager.updateLineageForEndReplaceSegments(tableConfig, "completed", null, lineage);

    assertEquals(lineage.getLineageEntry("reverted").getSegmentsTo(), List.of("orphan"));
    Set<String> routed = new HashSet<>(List.of("src1", "live", "orphan"));
    SegmentLineageUtils.filterSegmentsBasedOnLineageInPlace(routed, lineage);
    assertEquals(routed, Set.of("live"));
  }

  @Test
  public void testRevertedCleanupProtectsSegmentsReferencedByRecentInProgressEntry() {
    TableConfig tableConfig = refreshTableBuilder().build();
    SegmentLineage lineage = new SegmentLineage("testTable_OFFLINE");
    lineage.addLineageEntry("reverted",
        new LineageEntry(List.of("oldSrc"),
            List.of("activeSrc", "activeDst", "unprotectedLive", "unprotectedOrphan"),
            LineageEntryState.REVERTED, System.currentTimeMillis() - 2 * 24 * 60 * 60 * 1000L));
    lineage.addLineageEntry("inProgress",
        new LineageEntry(List.of("activeSrc"), List.of("activeDst"), LineageEntryState.IN_PROGRESS,
            System.currentTimeMillis()));

    List<String> firstSegmentsToDelete = new ArrayList<>();
    _lineageManager.updateLineageForRetention(tableConfig, lineage,
        List.of("oldSrc", "activeSrc", "activeDst", "unprotectedLive"), firstSegmentsToDelete, new HashSet<>());

    assertEquals(firstSegmentsToDelete, List.of("unprotectedLive"));
    assertTrue(lineage.getLineageEntries().containsKey("reverted"));

    List<String> secondSegmentsToDelete = new ArrayList<>();
    _lineageManager.updateLineageForRetention(tableConfig, lineage, List.of("oldSrc", "activeSrc", "activeDst"),
        secondSegmentsToDelete, new HashSet<>());

    assertEquals(new HashSet<>(secondSegmentsToDelete), Set.of("unprotectedLive", "unprotectedOrphan"));
    assertFalse(lineage.getLineageEntries().containsKey("reverted"));
    assertTrue(lineage.getLineageEntries().containsKey("inProgress"));
  }

  @Test
  public void testRevertedCleanupProtectsSourceOfAnotherExpiredEntry() {
    TableConfig tableConfig = refreshTableBuilder().build();
    long expiredTimestamp = System.currentTimeMillis() - 2 * 24 * 60 * 60 * 1000L;
    SegmentLineage lineage = new SegmentLineage("testTable_OFFLINE");
    lineage.addLineageEntry("reverted",
        new LineageEntry(List.of("oldSrc"), List.of("reusedSource"), LineageEntryState.REVERTED, expiredTimestamp));
    lineage.addLineageEntry("inProgress",
        new LineageEntry(List.of("reusedSource"), List.of("abandonedDestination"), LineageEntryState.IN_PROGRESS,
            expiredTimestamp));

    List<String> segmentsToDelete = new ArrayList<>();
    _lineageManager.updateLineageForRetention(tableConfig, lineage,
        List.of("oldSrc", "reusedSource", "abandonedDestination"), segmentsToDelete, new HashSet<>());

    assertFalse(segmentsToDelete.contains("reusedSource"),
        "Zombie cleanup must not delete a segment used as the source of another replacement");
    assertTrue(segmentsToDelete.contains("abandonedDestination"));
  }

  // ---------------------------------------------------------------------------
  // Unparseable retention period falls back to 1-day default
  // ---------------------------------------------------------------------------

  @Test
  public void testUnparseableReplacedRetentionFallsBackToDefault() {
    // An invalid period string should fall back to the 1-day default, so a recently-completed entry must NOT delete
    TableConfig tableConfig = refreshTableBuilder().setReplacedSegmentsRetentionPeriod("foo").build();

    String entryId = UUID.randomUUID().toString();
    long recentTimestamp = System.currentTimeMillis();
    SegmentLineage lineage = new SegmentLineage("testTable_OFFLINE");
    lineage.addLineageEntry(entryId,
        new LineageEntry(Arrays.asList("src1"), Arrays.asList("dst1"), LineageEntryState.COMPLETED, recentTimestamp));

    List<String> segmentsToDelete = new ArrayList<>();
    _lineageManager.updateLineageForRetention(tableConfig, lineage, Arrays.asList("src1", "dst1"), segmentsToDelete,
        new HashSet<>());

    assertFalse(segmentsToDelete.contains("src1"),
        "Unparseable replacedSegmentsRetentionPeriod must fall back to 1-day default");
  }

  @Test
  public void testUnparseableLineageCleanupRetentionFallsBackToDefault() {
    // An invalid period string should fall back to the 1-day default, so a recent IN_PROGRESS entry must NOT delete
    TableConfig tableConfig = refreshTableBuilder().setLineageEntryCleanupRetentionPeriod("notaperiod").build();

    String entryId = UUID.randomUUID().toString();
    long recentTimestamp = System.currentTimeMillis();
    SegmentLineage lineage = new SegmentLineage("testTable_OFFLINE");
    lineage.addLineageEntry(entryId,
        new LineageEntry(List.of(), Arrays.asList("dst1"), LineageEntryState.IN_PROGRESS,
            recentTimestamp));

    List<String> segmentsToDelete = new ArrayList<>();
    _lineageManager.updateLineageForRetention(tableConfig, lineage, Arrays.asList("dst1"), segmentsToDelete,
        new HashSet<>());

    assertFalse(segmentsToDelete.contains("dst1"),
        "Unparseable lineageEntryCleanupRetentionPeriod must fall back to 1-day default");
  }
}
