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
package org.apache.pinot.controller.api.resources;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import javax.ws.rs.core.HttpHeaders;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.controller.ControllerConf;
import org.apache.pinot.controller.api.exception.ControllerApplicationException;
import org.apache.pinot.spi.utils.CommonConstants;
import org.testng.annotations.Test;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


/// Tests warmup query management with a separate local directory per invocation.
public class PageCacheWarmupRestletResourceTest {
  @Test
  public void testWarmupQueriesByDatabase()
      throws Exception {
    Path dataDir = Files.createTempDirectory("page-cache-warmup");
    try {
      ControllerConf conf =
          new ControllerConf(Map.of(ControllerConf.CONFIG_OF_PAGE_CACHE_WARMUP_QUERIES_DATA_DIR, dataDir.toString()));
      PageCacheWarmupRestletResource resource = new PageCacheWarmupRestletResource(conf);
      HttpHeaders headers = mock(HttpHeaders.class);
      when(headers.getHeaderString(CommonConstants.DATABASE)).thenReturn("analytics");

      resource.storeWarmupQueries("events", "OFFLINE", null, null, "[\"SELECT COUNT(*) FROM events\"]");
      assertEquals(resource.getWarmupQueries("default.events", "OFFLINE", null, null).getEntity(),
          List.of("SELECT COUNT(*) FROM events"));
      resource.storeWarmupQueries("events", "OFFLINE", null, headers, "[\"SELECT MAX(ts) FROM events\"]");
      assertTrue(Files.exists(dataDir.resolve("analytics.events_OFFLINE/queries")));
      assertEquals(resource.getWarmupQueries("events_OFFLINE", "OFFLINE", null, headers).getEntity(),
          List.of("SELECT MAX(ts) FROM events"));
      assertEquals(resource.getWarmupQueries("events", "OFFLINE", null, headers).getEntity(),
          List.of("SELECT MAX(ts) FROM events"));
      assertEquals(resource.getWarmupQueries("analytics.events", "OFFLINE", null, null).getEntity(),
          List.of("SELECT MAX(ts) FROM events"));

      resource.deleteWarmupQueries("events", "OFFLINE", null, headers);
      assertFalse(Files.exists(dataDir.resolve("analytics.events_OFFLINE/queries")));
      assertEquals(resource.getWarmupQueries("events", "OFFLINE", null, null).getEntity(),
          List.of("SELECT COUNT(*) FROM events"));
    } finally {
      FileUtils.deleteDirectory(dataDir.toFile());
    }
  }

  @Test
  public void testInvalidTableType() {
    PageCacheWarmupRestletResource resource = new PageCacheWarmupRestletResource(new ControllerConf());
    assertEquals(expectThrows(ControllerApplicationException.class,
        () -> resource.storeWarmupQueries("events", "INVALID", null, null, "[\"SELECT 1\"]"))
        .getResponse().getStatus(), 400);
    assertEquals(expectThrows(ControllerApplicationException.class,
        () -> resource.getWarmupQueries("events", "INVALID", null, null)).getResponse().getStatus(), 400);
    assertEquals(expectThrows(ControllerApplicationException.class,
        () -> resource.deleteWarmupQueries("events", "INVALID", null, null)).getResponse().getStatus(), 400);
  }

  @Test
  public void testInvalidDatabaseName() {
    PageCacheWarmupRestletResource resource = new PageCacheWarmupRestletResource(new ControllerConf());
    HttpHeaders headers = mock(HttpHeaders.class);
    when(headers.getHeaderString(CommonConstants.DATABASE)).thenReturn("sales/archive");

    assertEquals(expectThrows(ControllerApplicationException.class,
        () -> resource.getWarmupQueries("events", "OFFLINE", null, headers)).getResponse().getStatus(), 403);
    assertEquals(expectThrows(ControllerApplicationException.class,
        () -> resource.storeWarmupQueries("events", "OFFLINE", null, headers, "[]")).getResponse().getStatus(), 403);
    assertEquals(expectThrows(ControllerApplicationException.class,
        () -> resource.deleteWarmupQueries("events", "OFFLINE", null, headers)).getResponse().getStatus(), 403);
  }
}
