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
package org.apache.pinot.server.access;

import java.lang.reflect.Method;
import javax.inject.Inject;
import javax.ws.rs.WebApplicationException;
import javax.ws.rs.container.ContainerRequestContext;
import javax.ws.rs.container.ContainerRequestFilter;
import javax.ws.rs.container.ResourceInfo;
import javax.ws.rs.core.Context;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;
import org.apache.pinot.core.auth.FineGrainedAccessControl;
import org.apache.pinot.core.auth.FineGrainedAuthUtils;
import org.apache.pinot.spi.auth.AuthorizationResult;


/// Applies administrative access control unless a service explicitly handles the matched method differently.
/// Jersey supplies request-scoped context proxies. The filter keeps no per-request state.
public abstract class AdminApiAccessControlFilter implements ContainerRequestFilter {
  @Inject
  private AccessControlFactory _accessControlFactory;

  @Context
  private ResourceInfo _resourceInfo;

  @Context
  private HttpHeaders _httpHeaders;

  @Override
  public final void filter(ContainerRequestContext requestContext) {
    Method endpointMethod = _resourceInfo.getResourceMethod();
    Object originalMethod = requestContext.getProperty(RequestMethodCaptureFilter.REQUEST_METHOD_PROPERTY);
    String requestMethod = originalMethod instanceof String method ? method : requestContext.getMethod();
    Class<?> resourceClass = _resourceInfo.getResourceClass();
    if (endpointMethod != null && isPublic(requestMethod, resourceClass, endpointMethod)) {
      return;
    }

    AccessControl accessControl = _accessControlFactory.create();
    if (endpointMethod == null || !checksDataAccess(resourceClass, endpointMethod)) {
      HttpRequesterIdentity requesterIdentity = new HttpRequesterIdentity(_httpHeaders);
      requesterIdentity.setEndpointUrl(requestContext.getUriInfo().getRequestUri().toString());
      AuthorizationResult authorizationResult = accessControl.authorizeAdminAccess(requesterIdentity);
      if (!authorizationResult.hasAccess()) {
        throw new WebApplicationException(Response.status(Response.Status.FORBIDDEN)
            .type(MediaType.TEXT_PLAIN_TYPE).entity("Forbidden").build());
      }
    }
    // Data handlers retain their own table permission check. The action grant is required on both paths.
    if (accessControl instanceof FineGrainedAccessControl fineGrained) {
      if (endpointMethod == null) {
        throw new WebApplicationException(Response.Status.FORBIDDEN);
      }
      FineGrainedAuthUtils.validateFineGrainedAuth(endpointMethod, requestContext.getUriInfo(), _httpHeaders,
          fineGrained);
    }
  }

  protected abstract boolean isPublic(String requestMethod, Class<?> resourceClass, Method endpointMethod);

  /// Only built-in data handlers that enforce table access may replace the administrative check.
  protected boolean checksDataAccess(Class<?> resourceClass, Method endpointMethod) {
    return false;
  }
}
