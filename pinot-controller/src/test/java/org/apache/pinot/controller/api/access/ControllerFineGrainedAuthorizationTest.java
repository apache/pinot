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
package org.apache.pinot.controller.api.access;

import java.io.IOException;
import java.net.URI;
import java.util.List;
import java.util.Map;
import javax.ws.rs.core.HttpHeaders;
import org.apache.pinot.controller.ControllerConf;
import org.apache.pinot.controller.helix.ControllerTest;
import org.apache.pinot.core.auth.Actions;
import org.apache.pinot.core.auth.TargetType;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.assertj.core.api.Assertions.assertThat;


/// Sends requests through the controller's authentication filter with an access control that grants only the
/// fine-grained permissions listed in a request header. Runs on a single thread.
public class ControllerFineGrainedAuthorizationTest extends ControllerTest {
  private static final String GRANTS_HEADER = "X-Test-Grants";
  private static final String TABLE = "missingTable";
  private static final String TABLE_STATE_PATH = "/tables/" + TABLE + "/state?type=OFFLINE&state=";
  private static final String INSTANCE_STATE_PATH = "/instances/Server_missing_1/state?state=";
  private static final String ENABLE_TABLE = tableGrant(TABLE, Actions.Table.ENABLE_TABLE);
  private static final String DISABLE_TABLE = tableGrant(TABLE, Actions.Table.DISABLE_TABLE);
  private static final String UPDATE_INSTANCE = clusterGrant(Actions.Cluster.UPDATE_INSTANCE);
  private static final String GET_INSTANCE = clusterGrant(Actions.Cluster.GET_INSTANCE);

  @BeforeClass
  public void setUp()
      throws Exception {
    startZk();
    Map<String, Object> configuration = getDefaultControllerConfiguration();
    configuration.put(ControllerConf.ACCESS_CONTROL_FACTORY_CLASS, HeaderGrantsAccessControlFactory.class.getName());
    startController(configuration);
  }

  @AfterClass(alwaysRun = true)
  public void tearDown() {
    stopController();
    stopZk();
  }

  // The targets do not exist, so 404 shows that an authorized request reached the endpoint.
  @DataProvider
  public Object[][] stateChanges() {
    return new Object[][]{
        {TABLE_STATE_PATH + "enable", ENABLE_TABLE, 404},
        {TABLE_STATE_PATH + "disable", DISABLE_TABLE, 404},
        {TABLE_STATE_PATH + "enable", DISABLE_TABLE, 403},
        {TABLE_STATE_PATH + "disable", ENABLE_TABLE, 403},
        {TABLE_STATE_PATH + "disable", tableGrant("otherTable", Actions.Table.DISABLE_TABLE), 403},
        {"/tables/" + TABLE + "_OFFLINE/state?type=OFFLINE&state=disable", DISABLE_TABLE, 404},
        {INSTANCE_STATE_PATH + "disable", UPDATE_INSTANCE, 404},
        {INSTANCE_STATE_PATH + "disable", GET_INSTANCE, 403},
        {INSTANCE_STATE_PATH + "queries_disable", GET_INSTANCE, 403}
    };
  }

  @Test(dataProvider = "stateChanges")
  public void testStateChangeRequiresAction(String path, String grant, int expectedStatus)
      throws IOException {
    assertThat(put(path, Map.of(GRANTS_HEADER, grant))).isEqualTo(expectedStatus);
  }

  @Test
  public void testTableStateChangeUsesDatabaseHeader()
      throws IOException {
    String path = TABLE_STATE_PATH + "disable";
    assertThat(put(path, Map.of("database", "db", GRANTS_HEADER, DISABLE_TABLE))).isEqualTo(403);
    assertThat(put(path, Map.of("database", "db", GRANTS_HEADER,
        tableGrant("db." + TABLE, Actions.Table.DISABLE_TABLE)))).isEqualTo(404);
    assertThat(put("/tables/db1." + TABLE + "/state?type=OFFLINE&state=disable",
        Map.of("database", "db2", GRANTS_HEADER, DISABLE_TABLE))).isEqualTo(400);
  }

  @Test
  public void testTagUpdateValidationRequiresGetInstance()
      throws IOException {
    assertThat(postEmptyTagUpdateValidation(UPDATE_INSTANCE)).isEqualTo(403);
    assertThat(postEmptyTagUpdateValidation(GET_INSTANCE)).isEqualTo(200);
  }

  private int put(String path, Map<String, String> headers)
      throws IOException {
    return getHttpClient().sendPutRequest(URI.create(_controllerBaseApiUrl + path), null, headers).getStatusCode();
  }

  private int postEmptyTagUpdateValidation(String grant)
      throws IOException {
    return getHttpClient().sendJsonPostRequest(URI.create(_controllerBaseApiUrl + "/instances/updateTags/validate"),
        "[]", Map.of(GRANTS_HEADER, grant)).getStatusCode();
  }

  private static String tableGrant(String table, String action) {
    return TargetType.TABLE + ":" + table + ":" + action;
  }

  private static String clusterGrant(String action) {
    return TargetType.CLUSTER + ":" + null + ":" + action;
  }

  /// Creates an access control that allows every CRUD access type, so only the fine-grained check can deny a request.
  /// Stateless and thread-safe.
  public static class HeaderGrantsAccessControlFactory implements AccessControlFactory {
    private static final AccessControl ACCESS_CONTROL = new AccessControl() {
      @Override
      public boolean hasAccess(HttpHeaders httpHeaders, TargetType targetType, String targetId, String action) {
        List<String> grants = httpHeaders.getRequestHeader(GRANTS_HEADER);
        return grants != null && grants.contains(targetType + ":" + targetId + ":" + action);
      }
    };

    @Override
    public AccessControl create() {
      return ACCESS_CONTROL;
    }
  }
}
