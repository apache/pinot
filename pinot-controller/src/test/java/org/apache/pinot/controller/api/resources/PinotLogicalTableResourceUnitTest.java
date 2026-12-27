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

import java.util.List;
import java.util.Map;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.Response;
import org.apache.pinot.controller.api.access.AccessControl;
import org.apache.pinot.controller.api.access.AccessControlFactory;
import org.apache.pinot.controller.api.access.AccessType;
import org.apache.pinot.controller.api.access.AllowAllAccessFactory;
import org.apache.pinot.controller.api.exception.ControllerApplicationException;
import org.apache.pinot.controller.helix.core.PinotHelixResourceManager;
import org.apache.pinot.core.auth.Actions;
import org.apache.pinot.core.auth.TargetType;
import org.apache.pinot.spi.data.LogicalTableConfig;
import org.apache.pinot.spi.data.PhysicalTableConfig;
import org.apache.pinot.spi.data.TimeBoundaryConfig;
import org.glassfish.grizzly.http.server.Request;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.apache.pinot.spi.utils.CommonConstants.DATABASE;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.expectThrows;


/// Tests authorization of physical sources before persisting a logical-table mapping.
public class PinotLogicalTableResourceUnitTest {
  @DataProvider
  public Object[][] operations() {
    return new Object[][]{{true}, {false}};
  }

  @Test(dataProvider = "operations")
  public void testRequiresUpdateAccessToEverySource(boolean create)
      throws Exception {
    PinotLogicalTableResource resource = new PinotLogicalTableResource();
    resource._pinotHelixResourceManager = mock(PinotHelixResourceManager.class);
    resource._accessControlFactory = mock(AccessControlFactory.class);
    AccessControl accessControl = mock(AccessControl.class);
    when(resource._accessControlFactory.create()).thenReturn(accessControl);
    HttpHeaders headers = mock(HttpHeaders.class);
    when(headers.getHeaderString(DATABASE)).thenReturn("analytics");
    Request request = mock(Request.class);
    String requestUrl = "http://localhost/logicalTables";
    when(request.getRequestURL()).thenReturn(new StringBuilder(requestUrl));

    LogicalTableConfig config = new LogicalTableConfig();
    config.setTableName("logical");
    config.setPhysicalTableConfigMap(Map.of("first_OFFLINE", new PhysicalTableConfig(),
        "second_OFFLINE", new PhysicalTableConfig()));
    config.setRefOfflineTableName("first_OFFLINE");
    config.setTimeBoundaryConfig(new TimeBoundaryConfig("min",
        Map.of("includedTables", List.of("analytics.clock_OFFLINE"))));
    String configJson = config.toSingleLineJsonString();

    when(accessControl.hasAccess("analytics.logical", AccessType.CREATE, headers, requestUrl)).thenReturn(true);
    when(accessControl.hasAccess(headers, TargetType.TABLE, "analytics.logical", Actions.Table.CREATE_TABLE))
        .thenReturn(true);
    when(accessControl.hasAccess("analytics.first", AccessType.UPDATE, headers, requestUrl)).thenReturn(true);
    when(accessControl.hasAccess(headers, TargetType.TABLE, "analytics.first", Actions.Table.UPDATE_TABLE_CONFIG))
        .thenReturn(true);

    ControllerApplicationException exception = expectThrows(ControllerApplicationException.class,
        () -> writeLogicalTable(resource, create, headers, request, configJson));
    assertEquals(exception.getResponse().getStatus(), Response.Status.FORBIDDEN.getStatusCode());
    verifyNoInteractions(resource._pinotHelixResourceManager);

    when(accessControl.hasAccess("analytics.second", AccessType.UPDATE, headers, requestUrl)).thenReturn(true);
    exception = expectThrows(ControllerApplicationException.class,
        () -> writeLogicalTable(resource, create, headers, request, configJson));
    assertEquals(exception.getResponse().getStatus(), Response.Status.FORBIDDEN.getStatusCode());
    verifyNoInteractions(resource._pinotHelixResourceManager);

    when(accessControl.hasAccess(headers, TargetType.TABLE, "analytics.second", Actions.Table.UPDATE_TABLE_CONFIG))
        .thenReturn(true);
    exception = expectThrows(ControllerApplicationException.class,
        () -> writeLogicalTable(resource, create, headers, request, configJson));
    assertEquals(exception.getResponse().getStatus(), Response.Status.FORBIDDEN.getStatusCode());
    verifyNoInteractions(resource._pinotHelixResourceManager);

    when(accessControl.hasAccess("analytics.clock", AccessType.UPDATE, headers, requestUrl)).thenReturn(true);
    when(accessControl.hasAccess(headers, TargetType.TABLE, "analytics.clock", Actions.Table.UPDATE_TABLE_CONFIG))
        .thenReturn(true);
    writeLogicalTable(resource, create, headers, request, configJson);
    if (create) {
      verify(resource._pinotHelixResourceManager).addLogicalTableConfig(any(LogicalTableConfig.class));
    } else {
      verify(resource._pinotHelixResourceManager).updateLogicalTableConfig(any(LogicalTableConfig.class));
    }
  }

  @Test(dataProvider = "operations")
  public void testRejectsMalformedTimeBoundarySourceList(boolean create) {
    PinotLogicalTableResource resource = new PinotLogicalTableResource();
    resource._pinotHelixResourceManager = mock(PinotHelixResourceManager.class);
    resource._accessControlFactory = new AllowAllAccessFactory();
    HttpHeaders headers = mock(HttpHeaders.class);
    Request request = mock(Request.class);
    when(request.getRequestURL()).thenReturn(new StringBuilder("http://localhost/logicalTables"));
    String configTemplate = """
        {
          "tableName": "logical",
          "physicalTableConfigMap": {"first_OFFLINE": {}},
          "refOfflineTableName": "first_OFFLINE",
          "timeBoundaryConfig": {"boundaryStrategy": "min", "parameters": {"includedTables": %s}}
        }
        """;
    for (String includedTables : List.of("null", "[null]", "[1]", "\"first_OFFLINE\"")) {
      String configJson = configTemplate.formatted(includedTables);
      ControllerApplicationException exception = expectThrows(ControllerApplicationException.class,
          () -> writeLogicalTable(resource, create, headers, request, configJson));
      assertEquals(exception.getResponse().getStatus(), Response.Status.BAD_REQUEST.getStatusCode());
      assertEquals(exception.getMessage(), "Invalid time boundary configuration");
    }
    verifyNoInteractions(resource._pinotHelixResourceManager);
  }

  private static void writeLogicalTable(PinotLogicalTableResource resource, boolean create, HttpHeaders headers,
      Request request, String configJson) {
    if (create) {
      resource.addLogicalTable(configJson, headers, request);
    } else {
      resource.updateLogicalTable("logical", headers, request, configJson);
    }
  }
}
