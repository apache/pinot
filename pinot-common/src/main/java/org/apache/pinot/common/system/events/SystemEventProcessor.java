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

package org.apache.pinot.common.system.events;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import org.apache.pinot.common.system.events.publisher.SystemEventPublisher;
import org.jctools.queues.MpscArrayQueue;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


//core class that handles the entire processing pipeline.
//listener captures an event, pushes it to a queue, consumer pulls it, transformer promotes cols
//and then hands it off to the relevant publisher which pushes it
public class SystemEventProcessor<E> implements AutoCloseable, Consumer<E> {

  private static final Logger LOGGER = LoggerFactory.getLogger(SystemEventProcessor.class);

  private final SystemEventComponent _component;
  private final SystemEventTransformer<E> _transformer;
  private final SystemEventPublisher _publisher;
  private final MpscArrayQueue<E> _queue;

  private final AtomicBoolean _started = new AtomicBoolean(false);
  private volatile boolean _running;
  private Thread _consumerThread;


  public SystemEventProcessor(SystemEventComponent component, SystemEventTransformer<E> transformer
  , SystemEventPublisher<E> publisher, int queueCapacity) {
    //here we initialize the following:
    //the bounded queue, get the column promotion configs from the controller for this component,
    //initialize the sys event transformer using them, initialize the publisher
    //initialize the consumer (that polls the bounded queue)

    if (queueCapacity <= 0) {
      throw new IllegalArgumentException("Queue capacity must be greater than zero.");
    }

    _component = component;
    _transformer = transformer;
    _publisher = publisher;
    _queue = new MpscArrayQueue<>(queueCapacity);

    LOGGER.info("Initializing System event process for :{}", component);
  }

  //submit an event to the queue, returns true if event was accepted and false if the event was
  //rejected.
  public boolean submitEvent(E event) {
    if (!_running) {
      return false;
    }

    boolean accepted = _queue.offer(event);

    if (!accepted) {
      LOGGER.warn("Failed to add event to queue for event: {}", event);
      return false;
    }

    return true;
  }

  public void start() {
    if (!_started.compareAndSet(false, true)) {
      return;
    }

    _running = true;
    _consumerThread = new Thread(this::consume, _component + "-system-event-consumer" );
    _consumerThread.start();
  }

  private void consume() {
    LOGGER.info("Starting system event consumer for: {}", _component);
    try {
      while (_running || !_queue.isEmpty()) {
        E event = _queue.poll();
        if (event == null) {
          //use better sleep mechanism to save from continuous spinning??
          Thread.sleep(1000);
        }
        processEvent(event);
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      LOGGER.warn("Interrupted consumer thread in : {}", _component, e);
    }
  }

  private void processEvent(E event) {
    try {
      _publisher.publishEvent(_transformer.transformEvent(event));
    } catch (Exception e) {
      LOGGER.error("Failed to process system event for component: {}", _component, e);
    }
  }

  @Override
  public void close() throws InterruptedException {
    _running = false;
    if (_consumerThread != null) {
      _consumerThread.join();
    }

    LOGGER.info("Closed system event processor for: {}", _component);
  }
}
