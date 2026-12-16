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
package org.apache.pinot.spi.eventlistener.query;

import java.util.function.Consumer;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.trace.RequestContext;


public class SystemEventBrokerQueryEventListener implements BrokerQueryEventListener {

  private Consumer<RequestContext> _eventConsumer;

  @Override
  public void init(PinotConfiguration eventListenerConfiguration) {
    //what does it do at init??
  }

  @Override
  public void init(PinotConfiguration eventListenerConfiguration, Consumer<RequestContext> eventConsumer) {
    init(eventListenerConfiguration);
    _eventConsumer = eventConsumer;
  }

  public void onQueryCompletion(RequestContext requestContext) {
    // on query completion, hand the request context off to the MPSC queue.
    // Let the consumer and queue
    //handle the column promotion and passing the message to the publisher.
    if  (_eventConsumer != null) {
      //only blocks till it hands it off to the MPSC queue
      _eventConsumer.accept(requestContext);
    }
  }
}
