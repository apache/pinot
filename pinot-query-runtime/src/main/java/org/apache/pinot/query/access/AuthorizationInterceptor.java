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
package org.apache.pinot.query.access;

import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;

public class AuthorizationInterceptor implements ServerInterceptor {
  private final QueryAccessControlFactory _accessControlFactory;

  public AuthorizationInterceptor(QueryAccessControlFactory accessControlFactory) {
    _accessControlFactory = accessControlFactory;
  }

  @Override
  public <T, R> ServerCall.Listener<T> interceptCall(ServerCall<T, R> call, Metadata headers,
      ServerCallHandler<T, R> next) {
    if (!_accessControlFactory.create().hasAccess(call.getAttributes(), headers)) {
      // Request metadata may include credentials. Never return it as response trailers.
      call.close(Status.PERMISSION_DENIED.withDescription("MSE Access Denied"), new Metadata());
      // Skip any future operations since we have closed the call
      return new ServerCall.Listener<T>() {
      };
    }
    return next.startCall(call, headers);
  }
}
