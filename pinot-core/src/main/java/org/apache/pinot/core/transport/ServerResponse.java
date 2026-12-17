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
package org.apache.pinot.core.transport;

import io.netty.channel.Channel;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;
import org.apache.pinot.common.datatable.DataTable;


/// The `ServerResponse` class contains the response and time info from a [ServerRoutingInstance].
@ThreadSafe
public class ServerResponse {
  private final long _startTimeMs;
  private final AtomicBoolean _completed = new AtomicBoolean(false);
  private volatile long _submitRequestTimeMs;
  // The channel the request was written to, so that a channel going down only affects the queries written to it
  private volatile Channel _channel;
  private volatile int _requestSentLatencyMs = -1;
  private volatile long _receiveDataTableTimeMs;
  private volatile DataTable _dataTable;
  private volatile int _responseSize;
  private volatile int _deserializationTimeMs;

  public ServerResponse(long startTimeMs) {
    _startTimeMs = startTimeMs;
  }

  @Nullable
  public DataTable getDataTable() {
    return _dataTable;
  }

  public int getSubmitDelayMs() {
    if (_submitRequestTimeMs != 0) {
      return (int) (_submitRequestTimeMs - _startTimeMs);
    } else {
      return -1;
    }
  }

  public int getRequestSentDelayMs() {
    return _requestSentLatencyMs;
  }

  public int getResponseDelayMs() {
    if (_receiveDataTableTimeMs == 0) {
      return -1;
    }
    if (_receiveDataTableTimeMs < _submitRequestTimeMs) {
      // We currently mark a request as submitted after sending the request to the server. In highQPS-lowLatency
      // usecases, there can be a race condition where the DataTable/response is received before the request is
      // marked as submitted. Return 0 to avoid reporting negative values.
      return 0;
    }

    return (int) (_receiveDataTableTimeMs - _submitRequestTimeMs);
  }

  public int getResponseSize() {
    return _responseSize;
  }

  public int getDeserializationTimeMs() {
    return _deserializationTimeMs;
  }

  @Override
  public String toString() {
    return String.format("%d,%d,%d,%d,%d", getSubmitDelayMs(), getResponseDelayMs(), getResponseSize(),
        getDeserializationTimeMs(), getRequestSentDelayMs());
  }

  @Nullable
  Channel getChannel() {
    return _channel;
  }

  /// Recorded right before the request is written, so that the channel going down is attributed to this query from
  /// the first byte on
  void setChannel(Channel channel) {
    _channel = channel;
  }

  void markRequestSubmitted() {
    _submitRequestTimeMs = System.currentTimeMillis();
  }

  void markRequestSent(int requestSentLatencyMs) {
    _requestSentLatencyMs = requestSentLatencyMs;
  }

  boolean tryClaimCompletion() {
    return _completed.compareAndSet(false, true);
  }

  boolean isCompleted() {
    return _completed.get();
  }

  void receiveDataTable(DataTable dataTable, int responseSize, int deserializationTimeMs) {
    _receiveDataTableTimeMs = System.currentTimeMillis();
    _dataTable = dataTable;
    _responseSize = responseSize;
    _deserializationTimeMs = deserializationTimeMs;
  }

  // Record synthetic error DataTable without setting receive timestamp so responseDelayMs remains -1
  void receiveDeserializationError(DataTable dataTable) {
    _dataTable = dataTable;
  }
}
