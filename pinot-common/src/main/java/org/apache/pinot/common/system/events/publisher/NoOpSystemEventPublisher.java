package org.apache.pinot.common.system.events.publisher;

import org.apache.pinot.common.system.events.SystemEvent;
import org.apache.pinot.spi.env.PinotConfiguration;


public class NoOpSystemEventPublisher implements SystemEventPublisher {

  @Override
  public void init(PinotConfiguration eventPublisherConfiguration) {
    //NoOP
  }

  @Override
  public void publishEvent(SystemEvent event) {
    //NoOp
  }

  @Override
  public void close()
      //NoOp
      throws Exception {

  }
}
