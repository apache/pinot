package org.apache.pinot.broker.system.event.transformer;

import org.apache.pinot.common.system.events.SystemEvent;
import org.apache.pinot.common.system.events.SystemEventTransformer;
import org.apache.pinot.spi.trace.RequestContext;


public class BrokerQueryEventTransformer implements SystemEventTransformer<RequestContext> {

  //transforms RequestContext into SystemEvent.
  @Override
  public SystemEvent transformEvent(RequestContext event) {
    //promote columns based on user input and then create the system event from it.
    return new SystemEvent();
  }

}
