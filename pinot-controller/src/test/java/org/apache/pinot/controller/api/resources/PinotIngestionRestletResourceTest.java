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

import javax.ws.rs.container.AsyncResponse;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.Response;
import org.apache.pinot.controller.api.access.AccessControl;
import org.apache.pinot.controller.api.access.AccessControlFactory;
import org.apache.pinot.controller.api.exception.ControllerApplicationException;
import org.apache.pinot.controller.helix.core.PinotHelixResourceManager;
import org.apache.pinot.spi.config.table.TableConfig;
import org.glassfish.jersey.media.multipart.FormDataMultiPart;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.Test;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;


/// Tests managed-view publication checks on the file and URI ingestion endpoints.
public class PinotIngestionRestletResourceTest {
  @Test
  public void testManagedViewIngestionRequiresPublisherPermission() {
    String tableNameWithType = "testView_OFFLINE";
    PinotIngestionRestletResource resource = new PinotIngestionRestletResource();
    resource._pinotHelixResourceManager = mock(PinotHelixResourceManager.class);
    resource._accessControlFactory = mock(AccessControlFactory.class);
    TableConfig tableConfig = mock(TableConfig.class);
    AccessControl accessControl = mock(AccessControl.class);
    when(resource._pinotHelixResourceManager.getTableConfig(tableNameWithType)).thenReturn(tableConfig);
    when(tableConfig.isMaterializedView()).thenReturn(true);
    when(resource._accessControlFactory.create()).thenReturn(accessControl);

    FormDataMultiPart multipart = mock(FormDataMultiPart.class);
    HttpHeaders headers = mock(HttpHeaders.class);
    AsyncResponse fileResponse = mock(AsyncResponse.class);
    AsyncResponse uriResponse = mock(AsyncResponse.class);
    String batchConfig = "{\"inputFormat\":\"csv\"}";
    resource.ingestFromFile(tableNameWithType, batchConfig, multipart, fileResponse, headers);
    resource.ingestFromURI(tableNameWithType, batchConfig, "https://example.invalid/input.csv", uriResponse, headers);

    ArgumentCaptor<ControllerApplicationException> failure =
        ArgumentCaptor.forClass(ControllerApplicationException.class);
    verify(fileResponse).resume(failure.capture());
    assertEquals(failure.getValue().getResponse().getStatus(), Response.Status.FORBIDDEN.getStatusCode());
    verify(uriResponse).resume(failure.capture());
    assertEquals(failure.getValue().getResponse().getStatus(), Response.Status.FORBIDDEN.getStatusCode());
    verify(accessControl, times(2)).canWriteMaterializedView(headers, tableNameWithType);
    verify(resource._pinotHelixResourceManager, times(2)).getTableConfig(tableNameWithType);
    verifyNoMoreInteractions(resource._pinotHelixResourceManager);
    verifyNoInteractions(multipart);
  }
}
