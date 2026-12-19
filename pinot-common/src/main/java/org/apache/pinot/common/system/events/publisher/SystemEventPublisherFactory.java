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

package org.apache.pinot.common.system.events.publisher;

import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.eventlistener.query.BrokerQueryEventListener;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static org.apache.pinot.spi.utils.CommonConstants.CONFIG_OF_BROKER_EVENT_LISTENER_CLASS_NAME;
import static org.apache.pinot.spi.utils.CommonConstants.DEFAULT_BROKER_EVENT_LISTENER_CLASS_NAME;


public class SystemEventPublisherFactory {
  private SystemEventPublisherFactory() {}

  private static final Logger LOGGER = LoggerFactory.getLogger(SystemEventPublisherFactory.class);

  public static final String CONFIG_OF_PUBLISHER_CLASS_NAME = "publisher.className";
  public static final String DEFAULT_PUBLISHER_CLASS_NAME =
      "org.apache.pinot.common.system.events.publisher.NoOpSystemEventPublisher";

  public static void init(PinotConfiguration pinotConfiguration) {
    //select the publisher based on users config.
    //the user can pass something like the package or class they want
    initializeSystemEventPublisher(pinotConfiguration);
  }

  private static <E> void initializeSystemEventPublisher(PinotConfiguration config) {
    String publisherClassName =
        config.getProperty(CONFIG_OF_PUBLISHER_CLASS_NAME, DEFAULT_PUBLISHER_CLASS_NAME);
    LOGGER.info("Initializing SystemEventPublisher with class name: {}", publisherClassName);
    try {
      SystemEventPublisher<E> publisher =
          (SystemEventPublisher<E>) Class.forName(publisherClassName).getDeclaredConstructor()
              .newInstance();
      publisher.init(config);
      LOGGER.info("Initialized SystemEventPublisher: {}", publisher.getClass().getName());
    } catch (Exception e) {
      throw new RuntimeException("Failed to initialize SystemEventPublisher: " + publisherClassName, e);
    }
  }
}
