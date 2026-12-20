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

import com.fasterxml.jackson.annotation.JsonProperty;


public class SystemEventEnvelope {
  private final long _eventId;
  private final long _timestamp;
  private final String _eventType;
  private final String _schemaVersion;

  public SystemEventEnvelope(long eventId, long timestamp, String eventType, String schemaVersion) {
    _eventId = eventId;
    _timestamp = timestamp;
    _eventType = eventType;
    _schemaVersion = schemaVersion;
  }

  @JsonProperty
  public long getEventId() {
    return _eventId;
  }

  @JsonProperty
  public long getTimestamp() {
    return _timestamp;
  }

  @JsonProperty
  public String getEventType() {
    return _eventType;
  }

  @JsonProperty
  public String getSchemaVersion() {
    return _schemaVersion;
  }
}
