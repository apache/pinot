package org.apache.pinot.spi.eventlistener.query;

import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.trace.RequestContext;


public class SystemEventBrokerQueryEventListener implements BrokerQueryEventListener {

  @Override
  public void init(PinotConfiguration eventListenerConfiguration) {
    //at init, create the bounded queue, initialize the consumer interface
    //get the config for the column promotion from the user.
  }

  public void onQueryCompletion(RequestContext requestContext) {
    // on query completion, hand the request context off to the queue, let the consumer p
  }


}
