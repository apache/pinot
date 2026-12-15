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
package org.apache.pinot.server.starter.helix;

import java.util.List;
import java.util.Map;
import org.apache.helix.HelixDataAccessor;
import org.apache.helix.HelixManager;
import org.apache.helix.NotificationContext;
import org.apache.helix.PropertyKey;
import org.apache.helix.model.InstanceConfig;
import org.apache.helix.model.LiveInstance;
import org.apache.pinot.query.mailbox.MailboxService;
import org.apache.pinot.spi.utils.CommonConstants;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyInt;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;


public class BrokerMailboxChannelRefreshHandlerTest {
  private static final PropertyKey.Builder KEY_BUILDER = new PropertyKey.Builder("testCluster");
  private static final String BROKER_ID = "Broker_brokerhost_8099";
  private static final String BROKER_HOST = "brokerhost";
  private static final int BROKER_MAILBOX_PORT = 8101;
  private static final String SERVER_ID = "Server_serverhost_8098";

  private AutoCloseable _mocks;

  @Mock
  private HelixManager _helixManager;

  @Mock
  private HelixDataAccessor _helixDataAccessor;

  @Mock
  private MailboxService _mailboxService;

  private BrokerMailboxChannelRefreshHandler _handler;

  @BeforeMethod
  public void setUp() {
    _mocks = MockitoAnnotations.openMocks(this);
    when(_helixManager.getHelixDataAccessor()).thenReturn(_helixDataAccessor);
    when(_helixDataAccessor.keyBuilder()).thenReturn(KEY_BUILDER);
    setBrokerMailboxPort(BROKER_MAILBOX_PORT);
    _handler = new BrokerMailboxChannelRefreshHandler(_mailboxService);
  }

  @AfterMethod
  public void tearDown()
      throws Exception {
    _mocks.close();
  }

  @Test
  public void testRefreshesChannelWhenBrokerSessionChanges() {
    setLiveInstances(Map.of(BROKER_ID, 1L));
    notifyChange(NotificationContext.Type.INIT);
    setLiveInstances(Map.of(BROKER_ID, 2L));
    notifyChange(NotificationContext.Type.CALLBACK);
    verify(_mailboxService).refreshChannel(BROKER_HOST, BROKER_MAILBOX_PORT);
  }

  @Test
  public void testDoesNotRefreshOnInitOrSameSession() {
    setLiveInstances(Map.of(BROKER_ID, 1L));
    notifyChange(NotificationContext.Type.INIT);
    notifyChange(NotificationContext.Type.CALLBACK);
    verify(_helixDataAccessor, never()).getProperty(KEY_BUILDER.instanceConfig(BROKER_ID));
    verify(_mailboxService, never()).refreshChannel(any(), anyInt());
  }

  @Test
  public void testIgnoresServers() {
    setLiveInstances(Map.of(SERVER_ID, 1L));
    notifyChange(NotificationContext.Type.INIT);
    setLiveInstances(Map.of(SERVER_ID, 2L));
    notifyChange(NotificationContext.Type.CALLBACK);
    verify(_helixDataAccessor, never()).getProperty(KEY_BUILDER.liveInstance(SERVER_ID));
    verify(_helixDataAccessor, never()).getProperty(KEY_BUILDER.instanceConfig(SERVER_ID));
    verify(_mailboxService, never()).refreshChannel(any(), anyInt());
  }

  @Test
  public void testDoesNotRefreshWithoutMailboxPort() {
    setBrokerMailboxPort(-1);
    setLiveInstances(Map.of(BROKER_ID, 1L));
    notifyChange(NotificationContext.Type.INIT);
    setLiveInstances(Map.of(BROKER_ID, 2L));
    notifyChange(NotificationContext.Type.CALLBACK);
    verify(_mailboxService, never()).refreshChannel(any(), anyInt());
  }

  @Test
  public void testRefreshesChannelWhenBrokerComesBack() {
    setLiveInstances(Map.of(BROKER_ID, 1L));
    notifyChange(NotificationContext.Type.INIT);
    setLiveInstances(Map.of());
    notifyChange(NotificationContext.Type.CALLBACK);
    setLiveInstances(Map.of(BROKER_ID, 2L));
    notifyChange(NotificationContext.Type.CALLBACK);
    verify(_mailboxService).refreshChannel(BROKER_HOST, BROKER_MAILBOX_PORT);
  }

  @Test
  public void testRefreshesChannelOnInitAfterZkReconnect() {
    setLiveInstances(Map.of(BROKER_ID, 1L));
    notifyChange(NotificationContext.Type.INIT);
    // The broker restarted while this server was disconnected from ZooKeeper
    setLiveInstances(Map.of(BROKER_ID, 2L));
    notifyChange(NotificationContext.Type.INIT);
    verify(_mailboxService).refreshChannel(BROKER_HOST, BROKER_MAILBOX_PORT);
  }

  @Test
  public void testRetriesAfterFailedRead() {
    setLiveInstances(Map.of(BROKER_ID, 1L));
    notifyChange(NotificationContext.Type.INIT);
    setLiveInstances(Map.of(BROKER_ID, 2L));
    doThrow(new RuntimeException("ZK read failed")).when(_helixDataAccessor)
        .getProperty(KEY_BUILDER.instanceConfig(BROKER_ID));
    notifyChange(NotificationContext.Type.CALLBACK);
    verify(_mailboxService, never()).refreshChannel(any(), anyInt());

    setBrokerMailboxPort(BROKER_MAILBOX_PORT);
    notifyChange(NotificationContext.Type.CALLBACK);
    verify(_mailboxService).refreshChannel(BROKER_HOST, BROKER_MAILBOX_PORT);
  }

  private void setLiveInstances(Map<String, Long> sessions) {
    when(_helixDataAccessor.getChildNames(KEY_BUILDER.liveInstances())).thenReturn(List.copyOf(sessions.keySet()));
    for (Map.Entry<String, Long> entry : sessions.entrySet()) {
      LiveInstance liveInstance = new LiveInstance(entry.getKey());
      liveInstance.getRecord().setEphemeralOwner(entry.getValue());
      doReturn(liveInstance).when(_helixDataAccessor).getProperty(KEY_BUILDER.liveInstance(entry.getKey()));
    }
  }

  private void setBrokerMailboxPort(int mailboxPort) {
    InstanceConfig config = new InstanceConfig(BROKER_ID);
    config.setHostName(BROKER_HOST);
    if (mailboxPort > 0) {
      config.getRecord().setIntField(CommonConstants.Helix.Instance.MULTI_STAGE_QUERY_ENGINE_MAILBOX_PORT_KEY,
          mailboxPort);
    }
    doReturn(config).when(_helixDataAccessor).getProperty(KEY_BUILDER.instanceConfig(BROKER_ID));
  }

  private void notifyChange(NotificationContext.Type type) {
    NotificationContext context = new NotificationContext(_helixManager);
    context.setType(type);
    _handler.onLiveInstanceChange(List.of(), context);
  }
}
