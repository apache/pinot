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


package org.apache.pinot.broker.system.event.transformer;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import org.apache.pinot.common.system.events.SystemEvent;
import org.apache.pinot.common.system.events.SystemEventComponent;
import org.apache.pinot.common.system.events.SystemEventEnvelope;
import org.apache.pinot.common.system.events.SystemEventIdGenerator;
import org.apache.pinot.common.system.events.SystemEventTransformer;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.apache.pinot.spi.trace.RequestContext;


public class BrokerQueryEventTransformer implements SystemEventTransformer<RequestContext> {

  private final SystemEventComponent _component;
  private final SystemEventIdGenerator _idGenerator;

  public BrokerQueryEventTransformer(SystemEventComponent component,
      SystemEventIdGenerator idGenerator) {
    _component = component;
    _idGenerator = idGenerator;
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
    long eventId = _idGenerator.get();

    //inject event type.
    //do plumbing of the event type here based on the error codes in the request context
    //there can also be cases where this is injected from earlier in the base broker request
    //handler.
    String eventType = inferEventType(requestContext);

    promotedAttributes.put("eventTimestamp", eventTimestamp);
    promotedAttributes.put("eventId", eventId);

    //static for now
    String schemaVersion = "v1";

    SystemEventEnvelope systemEventEnvelope = new SystemEventEnvelope(eventId, eventTimestamp,
        eventType, schemaVersion);

    return new SystemEvent(systemEventEnvelope, attributes, promotedAttributes);
  }

  //for now, let it be here. Probably move it post the POC to enum.
  private String inferEventType(RequestContext requestContext) {
    int errorCodeId = requestContext.getErrorCode();
    if (errorCodeId == 0) {
      return "QUERY_COMPLETED";
    }

    QueryErrorCode errorCode = QueryErrorCode.fromErrorCode(errorCodeId);
    switch (errorCode) {
      //rejected due to any reason.
      case TOO_MANY_REQUESTS:
      case WORKLOAD_BUDGET_EXCEEDED:
      case ACCESS_DENIED:
        return "QUERY_REJECTED";

      case BROKER_TIMEOUT:
      case EXECUTION_TIMEOUT:
      case QUERY_SCHEDULING_TIMEOUT:
        return "QUERY_TIMEOUT";

      default:
        return "QUERY_FAILED";
    }
  }
}
