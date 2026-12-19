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
package org.apache.pinot.broker.system.event.listener;

import org.apache.pinot.broker.system.event.transformer.BrokerQueryEventTransformer;
import org.apache.pinot.common.system.events.SystemEventComponent;
import org.apache.pinot.common.system.events.SystemEventIdGenerator;
import org.apache.pinot.common.system.events.SystemEventProcessor;
import org.apache.pinot.common.system.events.SystemEventTransformer;
import org.apache.pinot.common.system.events.publisher.SystemEventPublisher;
import org.apache.pinot.common.system.events.publisher.SystemEventPublisherFactory;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.eventlistener.query.BrokerQueryEventListener;
import org.apache.pinot.spi.trace.RequestContext;
import org.apache.pinot.spi.utils.CommonConstants;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static org.apache.pinot.spi.utils.CommonConstants.SystemEvents.Broker.DEFAULT_QUEUE_CAPACITY;


public class SystemEventBrokerQueryEventListener implements BrokerQueryEventListener {

  private static final Logger LOGGER = LoggerFactory.getLogger(SystemEventBrokerQueryEventListener.class);
  private SystemEventProcessor<RequestContext> _queryEventProcessor;

  @Override
  public void init(PinotConfiguration config) {

    //instantiate brokerquerytransformer
    SystemEventTransformer<RequestContext> transformer =
        new BrokerQueryEventTransformer(SystemEventComponent.BROKER, new SystemEventIdGenerator());

    //create publisher using the factory
    SystemEventPublisher publisher = SystemEventPublisherFactory.init(config);

    int queueCapacity = config.getProperty("queue.capacity", DEFAULT_QUEUE_CAPACITY);

    //initialize system event processor.
      _queryEventProcessor = new SystemEventProcessor<>(SystemEventComponent.BROKER, transformer,
          publisher, queueCapacity);

      _queryEventProcessor.start();
  }

  public void onQueryCompletion(RequestContext requestContext) {
    // on query completion, hand the request context off to the MPSC queue.
    // Let the consumer and queue
    //handle the column promotion and passing the message to the publisher.
    if (_queryEventProcessor.submitEvent(requestContext)) {
      LOGGER.info("Submitted event to the queue");
    } else {
      LOGGER.info("Queue rejected the event.");
    }
  }
}
