package org.apache.pinot.broker.system.event.transformer;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import org.apache.pinot.common.system.events.SystemEvent;
import org.apache.pinot.common.system.events.SystemEventComponent;
import org.apache.pinot.common.system.events.SystemEventTransformer;
import org.apache.pinot.spi.trace.RequestContext;


public class BrokerQueryEventTransformer implements SystemEventTransformer<RequestContext> {

  private final SystemEventComponent _component;

  public BrokerQueryEventTransformer(SystemEventComponent component) {
    _component = component;
  }

  private String getComponentKey(String key) {
    return _component.name().toLowerCase() + "_" + key;
  }

  private static final Set<String> PROMOTED_COLUMNS = Set.of(
      "brokerId",
      "processingTimeMillis",
      "numDocsScanned",
      "numSegmentsProcessed",
      "requestId"
  );

  @Override
  public SystemEvent transformEvent(RequestContext requestContext) {
    Map<String, Object> attributes = new HashMap<>();
    Map<String, Object> promotedAttributes = new HashMap<>();

    attributes.put(getComponentKey("brokerId"), requestContext.getBrokerId());
    attributes.put(getComponentKey("processingTimeMillis"), requestContext.getProcessingTimeMillis());
    attributes.put(getComponentKey("numDocsScanned"), requestContext.getNumDocsScanned());
    attributes.put(getComponentKey("numSegmentsProcessed"), requestContext.getNumSegmentsProcessed());
    attributes.put(getComponentKey("query"), requestContext.getQuery());
    attributes.put(getComponentKey("NumRowsResultSet"), requestContext.getNumRowsResultSet());
    //copy requestID to queryID
    attributes.put(getComponentKey("queryId"), requestContext.getRequestId());

    for (String column : PROMOTED_COLUMNS) {
      String key = getComponentKey(column);
      Object value = attributes.get(key);
      if (value != null) {
        promotedAttributes.put(key, value);
      }
    }

    //generate event timestamp
    long eventTimestamp = System.currentTimeMillis();


    //generate eventID
    //inject event type.

    return new SystemEvent(

        attributes,
        promotedAttributes
    )

  }
}