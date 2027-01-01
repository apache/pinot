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
package org.apache.pinot.server.api;

import java.lang.reflect.Method;
import javax.annotation.Priority;
import javax.ws.rs.HttpMethod;
import javax.ws.rs.Priorities;
import org.apache.pinot.server.access.AdminApiAccessControlFilter;
import org.apache.pinot.server.api.resources.HealthCheckResource;
import org.apache.pinot.server.api.resources.TablesResource;


/// Enforces the authorization boundary for the Server administrative API.
///
/// Only the Server health endpoints are public. Methods marked with [ServerDataAccess] retain their explicit table-data
/// access checks. Every other Server route, including custom resource routes, requires administrative authorization
/// from the configured Server access control.
@Priority(Priorities.AUTHENTICATION)
public class ServerAdminApiAccessControlFilter extends AdminApiAccessControlFilter {
  @Override
  protected boolean isPublic(String requestMethod, Class<?> resourceClass, Method endpointMethod) {
    return HttpMethod.GET.equals(requestMethod) && HealthCheckResource.class.equals(resourceClass)
        && endpointMethod.isAnnotationPresent(ServerPublicAccess.class);
  }

  @Override
  protected boolean checksDataAccess(Class<?> resourceClass, Method endpointMethod) {
    return TablesResource.class.equals(resourceClass) && endpointMethod.isAnnotationPresent(ServerDataAccess.class);
  }
}
