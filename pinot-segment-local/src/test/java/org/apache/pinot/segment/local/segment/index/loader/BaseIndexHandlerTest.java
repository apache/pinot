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

import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import org.apache.pinot.segment.spi.index.FieldIndexConfigs;
import org.apache.pinot.segment.spi.index.metadata.SegmentMetadataImpl;
import org.testng.annotations.Test;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotSame;
import static org.testng.Assert.assertSame;


public class BaseIndexHandlerTest {

  @Test
  public void testMapCoveringAllSegmentColumnsIsReturnedAsIs() {
    FieldIndexConfigs configs = new FieldIndexConfigs.Builder().build();
    // Extra entries (schema columns the segment lacks) do not force a copy
    Map<String, FieldIndexConfigs> configsByCol = Map.of("a", configs, "b", configs, "notInSegment", configs);

    assertSame(BaseIndexHandler.fillMissingSegmentColumns(configsByCol, metadataWithColumns("a", "b")),
        configsByCol);
  }

  @Test
  public void testMissingSegmentColumnsAreFilledInACopy() {
    FieldIndexConfigs configs = new FieldIndexConfigs.Builder().build();
    Map<String, FieldIndexConfigs> configsByCol = Map.of("a", configs);

    Map<String, FieldIndexConfigs> filled =
        BaseIndexHandler.fillMissingSegmentColumns(configsByCol, metadataWithColumns("a", "$docId"));

    assertNotSame(filled, configsByCol);
    assertEquals(filled, Map.of("a", configs, "$docId", FieldIndexConfigs.EMPTY));
    assertEquals(configsByCol, Map.of("a", configs));
  }

  private static SegmentMetadataImpl metadataWithColumns(String... columns) {
    SegmentMetadataImpl metadata = mock(SegmentMetadataImpl.class);
    when(metadata.getAllColumns()).thenReturn(new TreeSet<>(List.of(columns)));
    return metadata;
  }
}
