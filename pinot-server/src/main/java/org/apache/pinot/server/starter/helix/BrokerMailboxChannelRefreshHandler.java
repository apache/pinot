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

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import javax.annotation.Nullable;
import org.apache.helix.HelixDataAccessor;
import org.apache.helix.NotificationContext;
import org.apache.helix.PropertyKey;
import org.apache.helix.api.listeners.BatchMode;
import org.apache.helix.api.listeners.LiveInstanceChangeListener;
import org.apache.helix.api.listeners.PreFetch;
import org.apache.helix.model.InstanceConfig;
import org.apache.helix.model.LiveInstance;
import org.apache.pinot.query.mailbox.MailboxService;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.InstanceTypeUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/// Refreshes the gRPC mailbox channel to a broker when the broker restarts, so that the next send to it resolves the
/// broker's hostname again.
///
/// A broker that restarts on a fixed mailbox port keeps its address (hostname and port), so this server reuses the
/// channel it had to the old process. That channel resolved the hostname when the old connection was lost, and it
/// connects to that IP address again. When the broker comes back with a new IP address (for example in a new
/// Kubernetes pod), sends to it fail until gRPC gives up on the old address and resolves the hostname again.
///
/// A restart shows as a new ZooKeeper session of the broker's live instance. The broker creates its live instance
/// before it builds its routing, so the refresh happens before the broker can send this server a query. The first
/// callback only records the sessions. Each later callback, including the first one after this server reconnects to
/// ZooKeeper, refreshes the channel to every broker with a session that changed or that was not live before. Only the
/// live instances of brokers are read, and the instance configs of the brokers that restarted.
///
/// Thread-safety: the callbacks are synchronized, and the recorded sessions are read and written only in them.
@BatchMode(enabled = false)
@PreFetch(enabled = false)
public class BrokerMailboxChannelRefreshHandler implements LiveInstanceChangeListener {
  private static final Logger LOGGER = LoggerFactory.getLogger(BrokerMailboxChannelRefreshHandler.class);

  private final MailboxService _mailboxService;
  // ZooKeeper session of each live broker, null until the live instances were read once
  @Nullable
  private Map<String, String> _brokerSessions;

  public BrokerMailboxChannelRefreshHandler(MailboxService mailboxService) {
    _mailboxService = mailboxService;
  }

  @Override
  public synchronized void onLiveInstanceChange(List<LiveInstance> liveInstances, NotificationContext context) {
    // Pre-fetch is disabled, so the live instances list is empty. Ignore FINALIZE (listener unregistration).
    NotificationContext.Type type = context.getType();
    if (type != NotificationContext.Type.INIT && type != NotificationContext.Type.CALLBACK) {
      return;
    }
    HelixDataAccessor dataAccessor = context.getManager().getHelixDataAccessor();
    PropertyKey.Builder keyBuilder = dataAccessor.keyBuilder();
    try {
      Map<String, String> brokerSessions = new HashMap<>();
      for (String instance : dataAccessor.getChildNames(keyBuilder.liveInstances())) {
        if (InstanceTypeUtils.isBroker(instance)) {
          LiveInstance liveInstance = dataAccessor.getProperty(keyBuilder.liveInstance(instance));
          if (liveInstance != null) {
            brokerSessions.put(instance, liveInstance.getEphemeralOwner());
          }
        }
      }
      if (_brokerSessions != null) {
        for (Map.Entry<String, String> entry : brokerSessions.entrySet()) {
          String brokerId = entry.getKey();
          if (!Objects.equals(entry.getValue(), _brokerSessions.get(brokerId))) {
            refreshChannelToBroker(brokerId, dataAccessor.getProperty(keyBuilder.instanceConfig(brokerId)));
          }
        }
      }
      // Recorded only after all reads succeed, so that a failed read is retried on the next callback
      _brokerSessions = brokerSessions;
    } catch (Exception e) {
      LOGGER.warn("Failed to refresh the mailbox channels to restarted brokers", e);
    }
  }

  private void refreshChannelToBroker(String brokerId, @Nullable InstanceConfig config) {
    if (config == null) {
      return;
    }
    String hostname = config.getHostName();
    int mailboxPort =
        config.getRecord().getIntField(CommonConstants.Helix.Instance.MULTI_STAGE_QUERY_ENGINE_MAILBOX_PORT_KEY, -1);
    if (hostname == null || mailboxPort <= 0) {
      LOGGER.debug("Broker {} has no mailbox address, skipping channel refresh", brokerId);
      return;
    }
    if (_mailboxService.refreshChannel(hostname, mailboxPort)) {
      LOGGER.info("Broker {} restarted, refreshed mailbox channel to {}:{}", brokerId, hostname, mailboxPort);
    }
  }
}
