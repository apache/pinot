package org.apache.pinot.common.system.events.publisher;

import org.apache.pinot.common.system.events.SystemEvent;


public class KafkaSystemEventPublisher implements SystemEventPublisher {

  @Override
  public void publishEvent(SystemEvent event) {
    //publish an event to kafka
  }

  @Override
  public void close() {
    //shutdown the publisher post draining queue (in a time frame)
  }
}
