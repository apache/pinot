package org.apache.pinot.common.system.events.type;

public enum BrokerEventType {
  QUERY_COMPLETED,
  QUERY_REJECTED,
  QUERY_FAILED,
  QUERY_TIMEOUT
}
