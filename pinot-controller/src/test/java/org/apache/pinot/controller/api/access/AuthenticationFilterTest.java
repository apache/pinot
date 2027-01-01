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

package org.apache.pinot.controller.api.access;

import java.io.File;
import java.lang.annotation.Annotation;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Stream;
import javax.ws.rs.BeanParam;
import javax.ws.rs.DELETE;
import javax.ws.rs.GET;
import javax.ws.rs.HttpMethod;
import javax.ws.rs.NotAuthorizedException;
import javax.ws.rs.POST;
import javax.ws.rs.PUT;
import javax.ws.rs.PathParam;
import javax.ws.rs.QueryParam;
import javax.ws.rs.WebApplicationException;
import javax.ws.rs.container.ContainerRequestContext;
import javax.ws.rs.container.ResourceInfo;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.MultivaluedHashMap;
import javax.ws.rs.core.MultivaluedMap;
import javax.ws.rs.core.Response;
import javax.ws.rs.core.UriInfo;
import org.apache.pinot.common.auth.AuthProviderUtils;
import org.apache.pinot.common.auth.BasicAuthTokenUtils;
import org.apache.pinot.controller.api.resources.LLCSegmentCompletionHandlers;
import org.apache.pinot.controller.api.resources.LandingPageHandler;
import org.apache.pinot.controller.api.resources.PageCacheWarmupRestletResource;
import org.apache.pinot.controller.api.resources.PinotBrokerRestletResource;
import org.apache.pinot.controller.api.resources.PinotControllerAuthResource;
import org.apache.pinot.controller.api.resources.PinotControllerHealthCheck;
import org.apache.pinot.controller.api.resources.PinotControllerLogger;
import org.apache.pinot.controller.api.resources.PinotControllerPeriodicTaskRestletResource;
import org.apache.pinot.controller.api.resources.PinotInstanceRestletResource;
import org.apache.pinot.controller.api.resources.PinotQueryResource;
import org.apache.pinot.controller.api.resources.PinotSchemaRestletResource;
import org.apache.pinot.controller.api.resources.PinotSegmentRestletResource;
import org.apache.pinot.controller.api.resources.PinotTableRestletResource;
import org.apache.pinot.controller.api.resources.PinotTaskRestletResource;
import org.apache.pinot.controller.api.resources.ZookeeperResource;
import org.apache.pinot.core.auth.Actions;
import org.apache.pinot.core.auth.Authorize;
import org.apache.pinot.core.auth.ManualAuthorization;
import org.apache.pinot.core.auth.PublicAccess;
import org.apache.pinot.core.auth.TargetType;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.glassfish.grizzly.http.server.Request;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.*;


public class AuthenticationFilterTest {
  private final AuthenticationFilter _authFilter = new AuthenticationFilter();

  @Test
  public void testExtractTableNameWithTableNameInPathParams() throws Exception {
    MultivaluedMap<String, String> pathParams = new MultivaluedHashMap<>();
    MultivaluedMap<String, String> queryParams = new MultivaluedHashMap<>();
    pathParams.putSingle("tableName", "A");
    pathParams.putSingle("tableNameWithType", "B");
    pathParams.putSingle("schemaName", "C");
    queryParams.putSingle("tableName", "D");
    queryParams.putSingle("tableNameWithType", "E");
    queryParams.putSingle("schemaName", "F");
    assertEquals(AuthenticationFilter.extractTableName(allTableQueryParamsMethod(), pathParams, queryParams), "A");
  }

  @Test
  public void testExtractTableNameWithTableNameWithTypeInPathParams() throws Exception {
    MultivaluedMap<String, String> pathParams = new MultivaluedHashMap<>();
    MultivaluedMap<String, String> queryParams = new MultivaluedHashMap<>();
    pathParams.putSingle("tableNameWithType", "B");
    pathParams.putSingle("schemaName", "C");
    queryParams.putSingle("tableName", "D");
    queryParams.putSingle("tableNameWithType", "E");
    queryParams.putSingle("schemaName", "F");
    assertEquals(AuthenticationFilter.extractTableName(allTableQueryParamsMethod(), pathParams, queryParams), "B");
  }

  @Test
  public void testExtractTableNameWithSchemaNameInPathParams() throws Exception {
    MultivaluedMap<String, String> pathParams = new MultivaluedHashMap<>();
    MultivaluedMap<String, String> queryParams = new MultivaluedHashMap<>();
    pathParams.putSingle("schemaName", "C");
    queryParams.putSingle("tableName", "D");
    queryParams.putSingle("tableNameWithType", "E");
    queryParams.putSingle("schemaName", "F");
    assertEquals(AuthenticationFilter.extractTableName(allTableQueryParamsMethod(), pathParams, queryParams), "C");
  }

  @Test
  public void testExtractTableNameWithMaterializedViewNameInPathParams() throws Exception {
    MultivaluedMap<String, String> pathParams = new MultivaluedHashMap<>();
    MultivaluedMap<String, String> queryParams = new MultivaluedHashMap<>();
    pathParams.putSingle("materializedViewTableName", "mv_OFFLINE");

    assertEquals(AuthenticationFilter.extractTableName(allTableQueryParamsMethod(), pathParams, queryParams),
        "mv_OFFLINE");
  }

  @Test
  public void testExtractTableNameWithTableNameInQueryParams() throws Exception {
    MultivaluedMap<String, String> pathParams = new MultivaluedHashMap<>();
    MultivaluedMap<String, String> queryParams = new MultivaluedHashMap<>();
    queryParams.putSingle("tableName", "D");
    queryParams.putSingle("tableNameWithType", "E");
    queryParams.putSingle("schemaName", "F");
    assertEquals(AuthenticationFilter.extractTableName(allTableQueryParamsMethod(), pathParams, queryParams), "D");
  }

  @Test
  public void testExtractTableNameWithTableNameWithTypeInQueryParams() throws Exception {
    MultivaluedMap<String, String> pathParams = new MultivaluedHashMap<>();
    MultivaluedMap<String, String> queryParams = new MultivaluedHashMap<>();
    queryParams.putSingle("tableNameWithType", "E");
    queryParams.putSingle("schemaName", "F");
    assertEquals(AuthenticationFilter.extractTableName(allTableQueryParamsMethod(), pathParams, queryParams), "E");
  }

  @Test
  public void testExtractTableNameWithSchemaNameInQueryParams() throws Exception {
    MultivaluedMap<String, String> pathParams = new MultivaluedHashMap<>();
    MultivaluedMap<String, String> queryParams = new MultivaluedHashMap<>();
    queryParams.putSingle("schemaName", "F");
    assertEquals(AuthenticationFilter.extractTableName(allTableQueryParamsMethod(), pathParams, queryParams), "F");
  }

  @Test
  public void testExtractTableNameWithEmptyParams() throws Exception {
    MultivaluedMap<String, String> pathParams = new MultivaluedHashMap<>();
    MultivaluedMap<String, String> queryParams = new MultivaluedHashMap<>();
    assertNull(AuthenticationFilter.extractTableName(allTableQueryParamsMethod(), pathParams, queryParams));
  }

  private static Method allTableQueryParamsMethod()
      throws Exception {
    return AuthenticationFilterTest.class.getMethod("methodWithAllTableQueryParams", String.class, String.class,
        String.class);
  }

  @Test
  public void testAuthorizeTargetPreservesCoarseTableScope() throws Exception {
    MultivaluedMap<String, String> pathParams = new MultivaluedHashMap<>();
    MultivaluedMap<String, String> queryParams = new MultivaluedHashMap<>();
    queryParams.putSingle("tableName", "A");

    // A cluster endpoint that declares a table query parameter is table-scoped when the caller supplies it.
    Method clusterMethodWithTableParam =
        AuthenticationFilterTest.class.getMethod("methodWithClusterAuthorizationAndTableParam", String.class);
    assertEquals(AuthenticationFilter.extractTableName(clusterMethodWithTableParam, pathParams, queryParams), "A");

    queryParams.clear();
    assertNull(AuthenticationFilter.extractTableName(clusterMethodWithTableParam, pathParams, queryParams));

    queryParams.putSingle("tableName", "A");

    Method tableMethod = AuthenticationFilterTest.class.getMethod("methodWithTableAuthorization", String.class);
    assertEquals(AuthenticationFilter.extractTableName(tableMethod, pathParams, queryParams), "A");

    // The same rule applies to the annotated branch: an @Authorize paramName the endpoint never binds is not the
    // caller's to supply, so it resolves no table and the request stays cluster-scoped.
    Method unboundParamMethod =
        AuthenticationFilterTest.class.getMethod("methodWithTableAuthorizationAndUnboundParam");
    assertNull(AuthenticationFilter.extractTableName(unboundParamMethod, pathParams, queryParams));

    pathParams.putSingle("materializedViewTableName", "B");
    Method customTableParamMethod =
        AuthenticationFilterTest.class.getMethod("methodWithCustomTableParamAuthorization");
    assertEquals(AuthenticationFilter.extractTableName(customTableParamMethod, pathParams, queryParams), "B");

    pathParams.remove("materializedViewTableName");
    assertNull(AuthenticationFilter.extractTableName(customTableParamMethod, pathParams, queryParams));
  }

  /// `@BeanParam` and methods with no parameter annotations declare no query params, so `?tableName=` must not
  /// resolve a table. That pins the fail-closed direction if someone later widens `declaredQueryParams`.
  @Test
  public void testBeanParamAndUnannotatedMethodsFailClosed()
      throws Exception {
    MultivaluedMap<String, String> pathParams = new MultivaluedHashMap<>();
    MultivaluedMap<String, String> queryParams = new MultivaluedHashMap<>();
    queryParams.putSingle("tableName", "A");

    Method beanParamMethod = AuthenticationFilterTest.class.getMethod("methodWithBeanParam", Object.class);
    assertNull(AuthenticationFilter.extractTableName(beanParamMethod, pathParams, queryParams));

    Method tableBeanParamMethod =
        AuthenticationFilterTest.class.getMethod("methodWithTableAuthorizationAndBeanParam", Object.class);
    assertNull(AuthenticationFilter.extractTableName(tableBeanParamMethod, pathParams, queryParams));

    Method unannotatedMethod = AuthenticationFilterTest.class.getMethod("methodWithNoParameterAnnotations");
    assertNull(AuthenticationFilter.extractTableName(unannotatedMethod, pathParams, queryParams));
  }

  /// A caller must not be able to make a cluster endpoint look table-scoped by appending a table query parameter the
  /// endpoint never declared. `AccessControlUtils.validatePermission` picks the table-scoped or the cluster-wide check
  /// based on whether a table name was resolved, so an undeclared parameter honored here would let a principal scoped
  /// to one table pass the cluster check for every cluster endpoint.
  @Test
  public void testUndeclaredTableQueryParamDoesNotDowngradeClusterScope() throws Exception {
    MultivaluedMap<String, String> pathParams = new MultivaluedHashMap<>();
    MultivaluedMap<String, String> queryParams = new MultivaluedHashMap<>();

    Method clusterMethod = AuthenticationFilterTest.class.getMethod("methodWithClusterAuthorization");
    for (String key : List.of("tableName", "tableNameWithType", "materializedViewTableName", "schemaName")) {
      queryParams.clear();
      queryParams.putSingle(key, "A");
      assertNull(AuthenticationFilter.extractTableName(clusterMethod, pathParams, queryParams),
          "undeclared query parameter " + key + " must not resolve a table name");
    }

    // A cluster declaration stays authoritative even when its path includes a table filter.
    queryParams.clear();
    pathParams.putSingle("tableName", "A");
    assertNull(AuthenticationFilter.extractTableName(clusterMethod, pathParams, queryParams));
  }

  @Test
  public void testExplicitClusterTableScopeUsesPathAndQueryParameters() throws Exception {
    Method method = AuthenticationFilterTest.class.getMethod("methodWithClusterAuthorizationAndTableParam",
        String.class);
    MultivaluedMap<String, String> pathParams = new MultivaluedHashMap<>();
    MultivaluedMap<String, String> queryParams = new MultivaluedHashMap<>();
    pathParams.putSingle("tableName", "pathTable");
    queryParams.putSingle("tableName", "queryTable");
    assertEquals(AuthenticationFilter.extractTableName(method, pathParams, queryParams), "pathTable");
    pathParams.clear();
    assertEquals(AuthenticationFilter.extractTableName(method, pathParams, queryParams), "queryTable");
    queryParams.clear();
    assertNull(AuthenticationFilter.extractTableName(method, pathParams, queryParams));
  }

  @Test
  public void testTaskDebugFilterDoesNotGrantTableScope() {
    Method method = Arrays.stream(PinotTaskRestletResource.class
        .getDeclaredMethods()).filter(candidate -> candidate.getName().equals("getTaskDebugInfo"))
        .findFirst().orElseThrow();
    MultivaluedMap<String, String> queryParams = new MultivaluedHashMap<>();
    queryParams.putSingle("tableName", "ownedTable_OFFLINE");
    assertNull(AuthenticationFilter.extractTableName(method, new MultivaluedHashMap<>(), queryParams));
  }

  @Test
  public void testDeclaredTableQueryParamScopesRequest() throws Exception {
    MultivaluedMap<String, String> pathParams = new MultivaluedHashMap<>();
    MultivaluedMap<String, String> queryParams = new MultivaluedHashMap<>();

    Method typedTableParamMethod = AuthenticationFilterTest.class.getMethod(
        "methodWithClusterAuthorizationAndTypedTableParam", String.class);
    queryParams.putSingle("tableNameWithType", "A");
    assertEquals(AuthenticationFilter.extractTableName(typedTableParamMethod, pathParams, queryParams), "A");

    // Only the declared key counts, even when an undeclared one of higher precedence is also supplied.
    queryParams.putSingle("tableName", "B");
    assertEquals(AuthenticationFilter.extractTableName(typedTableParamMethod, pathParams, queryParams), "A");

    Method schemaParamMethod =
        AuthenticationFilterTest.class.getMethod("methodWithClusterAuthorizationAndSchemaParam", String.class);
    queryParams.clear();
    queryParams.putSingle("schemaName", "C");
    assertEquals(AuthenticationFilter.extractTableName(schemaParamMethod, pathParams, queryParams), "C");
  }

  @Test
  public void testExtractAccessTypeWithAuthAnnotation() throws Exception {
    Method method = AuthenticationFilterTest.class.getMethod("methodWithAuthAnnotation");
    assertEquals(AccessType.UPDATE, _authFilter.extractAccessType(method));
  }

  @Test
  public void testExtractAccessTypeWithMissingAuthAnnotation() throws Exception {
    Method method = AuthenticationFilterTest.class.getMethod("methodWithGet");
    assertEquals(AccessType.READ, _authFilter.extractAccessType(method));
    method = AuthenticationFilterTest.class.getMethod("methodWithPost");
    assertEquals(AccessType.CREATE, _authFilter.extractAccessType(method));
    method = AuthenticationFilterTest.class.getMethod("methodWithPut");
    assertEquals(AccessType.UPDATE, _authFilter.extractAccessType(method));
    method = AuthenticationFilterTest.class.getMethod("methodWithDelete");
    assertEquals(AccessType.DELETE, _authFilter.extractAccessType(method));
  }

  @Test
  public void testMutatingGetEndpointDeclaresUpdateAccess() throws Exception {
    Method method = PinotControllerPeriodicTaskRestletResource.class.getMethod("runPeriodicTask", String.class,
        String.class, String.class, HttpHeaders.class);
    assertEquals(_authFilter.extractAccessType(method), AccessType.UPDATE);
  }

  @Test
  public void testReadOnlyEndpointsDeclareReadAccess() {
    assertReadAccess(PinotQueryResource.class, "validateMultiStageQuery", "extractTableNames");
    assertReadAccess(PinotInstanceRestletResource.class, "instanceTagUpdateSafetyCheck");
    assertReadAccess(PinotTableRestletResource.class, "rebalanceStatus");
    assertReadAccess(PinotControllerLogger.class, "downloadLogFile", "downloadLogFileFromInstance");
  }

  @Test
  public void testTimeWindowSegmentDeletionDeclaresTableAuthorization()
      throws Exception {
    Method method = PinotSegmentRestletResource.class.getMethod("deleteSegmentsWithTimeWindow", String.class,
        String.class, boolean.class, String.class, String.class, boolean.class, String.class, HttpHeaders.class);
    assertEquals(method.getAnnotation(Authenticate.class).value(), AccessType.DELETE);
    Authorize authorize = method.getAnnotation(Authorize.class);
    assertNotNull(authorize);
    assertEquals(authorize.targetType(), TargetType.TABLE);
    assertEquals(authorize.action(), Actions.Table.DELETE_SEGMENT);

    MultivaluedMap<String, String> pathParams = new MultivaluedHashMap<>();
    pathParams.putSingle("tableName", "someTable");
    assertEquals(AuthenticationFilter.extractTableName(method, pathParams, new MultivaluedHashMap<>()), "someTable");
  }

  @Test
  public void testSegmentCompletionGetEndpointsDeclareCreateAccess() {
    MultivaluedMap<String, String> pathParams = new MultivaluedHashMap<>();
    MultivaluedMap<String, String> queryParams = new MultivaluedHashMap<>();
    queryParams.putSingle("tableName", "someTable");
    for (String methodName : new String[]{"extendBuildTime", "segmentConsumed", "segmentStoppedConsuming",
        "segmentCommitStart", "reduceSegmentSize"}) {
      Method method = Arrays.stream(LLCSegmentCompletionHandlers.class.getDeclaredMethods())
          .filter(candidate -> candidate.getName().equals(methodName)).findFirst().orElseThrow();
      assertEquals(_authFilter.extractAccessType(method), AccessType.CREATE);
      assertEquals(method.getAnnotation(Authorize.class).action(), Actions.Cluster.COMMIT_SEGMENT);
      // These callbacks name no table, so they take the cluster-wide check. That is why a table-scoped server token
      // is denied and realtime commit stalls — the consequence documented on BaseBasicAuthAccessControl.
      assertNull(AuthenticationFilter.extractTableName(method, pathParams, queryParams),
          methodName + " must not resolve a table name");
    }
  }

  @Test
  public void testControllerEndpointsDeclareAccessPolicy()
      throws Exception {
    Set<Method> publicEndpoints = new HashSet<>();
    for (Class<?> resourceClass : controllerResourceClasses()) {
      for (Method method : resourceClass.getDeclaredMethods()) {
        List<String> verbs = Arrays.stream(method.getDeclaredAnnotations())
            .map(annotation -> annotation.annotationType().getAnnotation(HttpMethod.class))
            .filter(Objects::nonNull).map(HttpMethod::value).toList();
        if (verbs.isEmpty()) {
          continue;
        }
        if (method.isAnnotationPresent(PublicAccess.class)) {
          assertEquals(verbs, List.of(HttpMethod.GET), method.toString());
          assertFalse(method.isAnnotationPresent(Authenticate.class), method.toString());
          assertFalse(method.isAnnotationPresent(ManualAuthorization.class), method.toString());
          publicEndpoints.add(method);
        } else if (!method.isAnnotationPresent(ManualAuthorization.class)) {
          assertNotNull(method.getAnnotation(Authenticate.class), "Missing access policy on " + method);
        }
      }
    }
    assertEquals(publicEndpoints, Set.of(
        LandingPageHandler.class.getMethod("getIndexPage"),
        PinotControllerHealthCheck.class.getMethod("checkHealth"),
        PinotControllerAuthResource.class.getMethod("info"),
        PinotControllerAuthResource.class.getMethod("verify", String.class, AccessType.class, String.class),
        PinotControllerAuthResource.class.getMethod("verifyV2", String.class, AccessType.class, String.class),
        PinotSchemaRestletResource.class.getMethod("getFieldSpecMetadata")));
  }

  @Test
  public void testPublicAccessFollowsMatchedResourceMethod()
      throws Exception {
    AuthenticationFilter filter = new AuthenticationFilter();
    BasicAuthAccessControlFactory factory = new BasicAuthAccessControlFactory();
    String prefix = "controller.admin.access.control.principals";
    factory.init(new PinotConfiguration(Map.of(prefix, "user", prefix + ".user.password", "password")));
    filter._accessControlFactory = factory;
    filter._httpHeaders = mock(HttpHeaders.class);
    filter._resourceInfo = mock(ResourceInfo.class);

    // Keep the same synthetic request and vary only the method matched by Jersey.
    Request request = mock(Request.class);
    when(request.getRequestURI()).thenReturn("/test-route");
    when(request.getContextPath()).thenReturn("");
    filter._requestProvider = () -> request;
    UriInfo uriInfo = mock(UriInfo.class);
    when(uriInfo.getPath()).thenReturn("test-route");
    when(uriInfo.getPathParameters()).thenReturn(new MultivaluedHashMap<>());
    when(uriInfo.getQueryParameters()).thenReturn(new MultivaluedHashMap<>());
    ContainerRequestContext context = mock(ContainerRequestContext.class);
    when(context.getUriInfo()).thenReturn(uriInfo);
    when(context.getMethod()).thenReturn(HttpMethod.GET);

    when(filter._resourceInfo.getResourceMethod())
        .thenReturn(PinotControllerHealthCheck.class.getMethod("getUptime"));
    expectThrows(NotAuthorizedException.class, () -> filter.filter(context));

    AccessControl annotatedOnly = mock(AccessControl.class);
    when(annotatedOnly.protectAnnotatedOnly()).thenReturn(true);
    filter._accessControlFactory = () -> annotatedOnly;
    WebApplicationException denial = expectThrows(WebApplicationException.class, () -> filter.filter(context));
    assertEquals(denial.getResponse().getStatus(), Response.Status.FORBIDDEN.getStatusCode());
    verify(annotatedOnly).hasAccess(AccessType.READ, filter._httpHeaders, "/test-route");

    filter._accessControlFactory = factory;
    when(filter._resourceInfo.getResourceMethod())
        .thenReturn(PinotControllerHealthCheck.class.getMethod("checkHealth"));
    filter.filter(context);
  }

  /// Guards the assumption stated on [org.apache.pinot.core.auth.FineGrainedAuthUtils#getDeclaredQueryParams]: a
  /// table target's parameter must be bound as a `@PathParam` or a method-level `@QueryParam`. An endpoint binding it
  /// via `@BeanParam` or field injection would resolve no table and hard-fail with 400 for every caller, admin
  /// included. Cluster endpoints opting into table scope must also bind their `tableScopeParam`, otherwise a typo
  /// would silently retain cluster-wide scope and deny table-scoped callers.
  @Test
  public void testAuthorizeTableParamsAreBoundOnTheMethod()
      throws Exception {
    List<Class<?>> resourceClasses = controllerResourceClasses();
    assertTrue(resourceClasses.size() > 20, "expected to discover the controller resource classes, found "
        + resourceClasses.size());
    List<String> violations = new ArrayList<>();
    for (Class<?> resourceClass : resourceClasses) {
      for (Method method : resourceClass.getDeclaredMethods()) {
        Authorize authorize = method.getAnnotation(Authorize.class);
        if (authorize == null) {
          continue;
        }
        String parameterName;
        if (authorize.targetType() == TargetType.TABLE) {
          parameterName = authorize.paramName();
        } else if (authorize.targetType() == TargetType.CLUSTER && !authorize.tableScopeParam().isEmpty()) {
          parameterName = authorize.tableScopeParam();
        } else {
          continue;
        }
        if (!bindsParameter(method, parameterName)) {
          violations.add(resourceClass.getSimpleName() + "#" + method.getName() + " declares table parameter '"
              + parameterName + "'");
        }
      }
    }
    assertTrue(violations.isEmpty(), "@Authorize table parameters must be bound as @PathParam or @QueryParam: "
        + violations);
  }

  /// Loads every class in the controller's `api.resources` package from the compiled output, so the guard covers
  /// endpoints added later without anyone having to remember to list them here.
  private static List<Class<?>> controllerResourceClasses()
      throws Exception {
    String packageName = PinotTableRestletResource.class.getPackageName();
    // Resolve through URI so a build path containing spaces or other escaped characters still works.
    Path classesRoot = Path.of(
        PinotTableRestletResource.class.getProtectionDomain().getCodeSource().getLocation().toURI());
    Path packageRoot = classesRoot.resolve(packageName.replace('.', '/'));
    List<Class<?>> classes = new ArrayList<>();
    // Walked recursively so sub-packages such as api.resources.ddl are covered as they are added.
    try (Stream<Path> paths = Files.walk(packageRoot)) {
      for (Path classFile : paths.filter(Files::isRegularFile).toList()) {
        String fileName = classFile.getFileName().toString();
        if (!fileName.endsWith(".class") || fileName.contains("$")) {
          continue;
        }
        String relative = classesRoot.relativize(classFile).toString();
        String className = relative.substring(0, relative.length() - ".class".length())
            .replace(File.separatorChar, '.');
        try {
          classes.add(Class.forName(className));
        } catch (ClassNotFoundException | NoClassDefFoundError e) {
          // Not loadable in the test classpath; it cannot serve requests either.
        }
      }
    }
    return classes;
  }

  private static boolean bindsParameter(Method method, String parameterName) {
    for (Annotation[] parameterAnnotations : method.getParameterAnnotations()) {
      for (Annotation annotation : parameterAnnotations) {
        if (annotation instanceof PathParam pathParam && pathParam.value().equals(parameterName)) {
          return true;
        }
        if (annotation instanceof QueryParam queryParam && queryParam.value().equals(parameterName)) {
          return true;
        }
      }
    }
    return false;
  }

  @Test
  public void testBrokerForTableEndpointDeclaresTableAuthorization() throws Exception {
    Method method = PinotBrokerRestletResource.class.getMethod("getBrokersForTableV2", String.class, String.class,
        String.class, HttpHeaders.class);
    Authorize authorize = method.getAnnotation(Authorize.class);
    assertEquals(authorize.targetType(), TargetType.TABLE);
    assertEquals(authorize.paramName(), "tableName");
    assertEquals(authorize.action(), Actions.Table.GET_BROKER);
  }

  private void assertReadAccess(Class<?> resourceClass, String... methodNames) {
    for (String methodName : methodNames) {
      Method method = Arrays.stream(resourceClass.getDeclaredMethods())
          .filter(candidate -> candidate.getName().equals(methodName)).findFirst().orElseThrow();
      assertEquals(_authFilter.extractAccessType(method), AccessType.READ,
          resourceClass.getSimpleName() + "." + methodName);
    }
  }

  @DataProvider
  public Object[][] warmupActions() {
    return new Object[][]{
        {"getWarmupQueries", AccessType.READ, Actions.Table.GET_PAGE_CACHE_WARMUP_QUERIES},
        {"storeWarmupQueries", AccessType.CREATE, Actions.Table.STORE_PAGE_CACHE_WARMUP_QUERIES},
        {"deleteWarmupQueries", AccessType.DELETE, Actions.Table.DELETE_PAGE_CACHE_WARMUP_QUERIES}
    };
  }

  @Test(dataProvider = "warmupActions")
  public void testWarmupActionWithoutDefaultAccess(String methodName, AccessType type, String action)
      throws Exception {
    AuthenticationFilter filter = new AuthenticationFilter();
    AccessControl access = mock(AccessControl.class);
    filter._accessControlFactory = () -> access;
    HttpHeaders headers = mock(HttpHeaders.class);
    filter._httpHeaders = headers;
    filter._resourceInfo = mock(ResourceInfo.class);
    Method method = Arrays.stream(PageCacheWarmupRestletResource.class.getDeclaredMethods())
        .filter(candidate -> candidate.getName().equals(methodName)).findFirst().orElseThrow();
    when(filter._resourceInfo.getResourceMethod()).thenReturn(method);
    Request request = mock(Request.class);
    String path = "/pagecache/queries/orders";
    when(request.getRequestURI()).thenReturn(path);
    when(request.getContextPath()).thenReturn("");
    filter._requestProvider = () -> request;
    UriInfo uri = mock(UriInfo.class);
    when(uri.getPathParameters()).thenReturn(new MultivaluedHashMap<>(Map.of("tableName", "orders")));
    when(uri.getQueryParameters()).thenReturn(new MultivaluedHashMap<>());
    ContainerRequestContext context = mock(ContainerRequestContext.class);
    when(context.getUriInfo()).thenReturn(uri);

    when(access.defaultAccess(headers)).thenReturn(false);
    when(access.hasAccess("orders", type, headers, path)).thenReturn(true);
    when(access.hasAccess(headers, TargetType.TABLE, "orders", action)).thenReturn(true, false);
    filter.filter(context);
    WebApplicationException denied = expectThrows(WebApplicationException.class, () -> filter.filter(context));
    assertEquals(denied.getResponse().getStatus(), Response.Status.FORBIDDEN.getStatusCode());
    verify(access, never()).defaultAccess(headers);
  }

  @Test
  public void testRawZooKeeperReadIsProtectedWhenProtectAnnotatedOnly()
      throws Exception {
    AuthenticationFilter authFilter = new AuthenticationFilter();
    AccessControl accessControl = mock(AccessControl.class);
    when(accessControl.protectAnnotatedOnly()).thenReturn(true);

    AccessControlFactory accessControlFactory = mock(AccessControlFactory.class);
    when(accessControlFactory.create()).thenReturn(accessControl);
    authFilter._accessControlFactory = accessControlFactory;

    Request request = mock(Request.class);
    when(request.getRequestURI()).thenReturn("/zk/get");
    when(request.getContextPath()).thenReturn("");
    authFilter._requestProvider = () -> request;

    ResourceInfo resourceInfo = mock(ResourceInfo.class);
    when(resourceInfo.getResourceMethod()).thenReturn(ZookeeperResource.class.getMethod("getData", String.class));
    authFilter._resourceInfo = resourceInfo;

    HttpHeaders httpHeaders = mock(HttpHeaders.class);
    authFilter._httpHeaders = httpHeaders;

    UriInfo uriInfo = mock(UriInfo.class);
    when(uriInfo.getPath()).thenReturn("zk/get");
    when(uriInfo.getPathParameters()).thenReturn(new MultivaluedHashMap<>());
    when(uriInfo.getQueryParameters()).thenReturn(new MultivaluedHashMap<>());
    ContainerRequestContext requestContext = mock(ContainerRequestContext.class);
    when(requestContext.getUriInfo()).thenReturn(uriInfo);

    when(accessControl.hasAccess(AccessType.READ, httpHeaders, "/zk/get")).thenReturn(true);
    when(accessControl.hasAccess(httpHeaders, TargetType.CLUSTER, null, Actions.Cluster.GET_ZNODE)).thenReturn(false);

    WebApplicationException exception = expectThrows(WebApplicationException.class,
        () -> authFilter.filter(requestContext));
    assertEquals(exception.getResponse().getStatus(), Response.Status.FORBIDDEN.getStatusCode());
    verify(accessControl).hasAccess(httpHeaders, TargetType.CLUSTER, null, Actions.Cluster.GET_ZNODE);

    when(resourceInfo.getResourceMethod())
        .thenReturn(AuthenticationFilterTest.class.getMethod("methodWithClusterAuthorization"));
    authFilter.filter(requestContext);
  }

  @DataProvider(name = "znodePermissions")
  public Object[][] znodePermissions() {
    return new Object[][]{
        {"*", "*", "read," + Actions.Cluster.GET_ZNODE, true},
        {"*", "*", "read", false},
        {"*", "*", "*", false},
        {"ownedTable", "*", "read," + Actions.Cluster.GET_ZNODE, false},
        {"*", "otherTable", "read," + Actions.Cluster.GET_ZNODE, false}
    };
  }

  @Test(dataProvider = "znodePermissions")
  public void testGetZnodeRequiresExplicitPermission(String tables, String excludeTables, String permissions,
      boolean allowed)
      throws Exception {
    AuthenticationFilter authFilter = new AuthenticationFilter();
    BasicAuthAccessControlFactory factory = new BasicAuthAccessControlFactory();
    String prefix = "controller.admin.access.control.principals";
    factory.init(new PinotConfiguration(Map.of(prefix, "user", prefix + ".user.password", "password",
        prefix + ".user.tables", tables, prefix + ".user.excludeTables", excludeTables,
        prefix + ".user.permissions", permissions)));
    authFilter._accessControlFactory = factory;

    Request request = mock(Request.class);
    when(request.getRequestURI()).thenReturn("/zk/get");
    when(request.getContextPath()).thenReturn("");
    authFilter._requestProvider = () -> request;
    authFilter._resourceInfo = mock(ResourceInfo.class);
    when(authFilter._resourceInfo.getResourceMethod())
        .thenReturn(ZookeeperResource.class.getMethod("getData", String.class));
    authFilter._httpHeaders = mock(HttpHeaders.class);
    when(authFilter._httpHeaders.getRequestHeader(HttpHeaders.AUTHORIZATION))
        .thenReturn(List.of(BasicAuthTokenUtils.toBasicAuthToken("user", "password")));

    UriInfo uriInfo = mock(UriInfo.class);
    when(uriInfo.getPath()).thenReturn("zk/get");
    when(uriInfo.getPathParameters()).thenReturn(new MultivaluedHashMap<>());
    MultivaluedMap<String, String> queryParams = new MultivaluedHashMap<>();
    when(uriInfo.getQueryParameters()).thenReturn(queryParams);
    ContainerRequestContext requestContext = mock(ContainerRequestContext.class);
    when(requestContext.getUriInfo()).thenReturn(uriInfo);

    for (boolean spoofTableScope : new boolean[]{false, true}) {
      if (spoofTableScope) {
        queryParams.putSingle("tableName", "ownedTable");
      }
      if (allowed) {
        authFilter.filter(requestContext);
      } else {
        WebApplicationException exception = expectThrows(WebApplicationException.class,
            () -> authFilter.filter(requestContext));
        assertEquals(exception.getResponse().getStatus(), Response.Status.FORBIDDEN.getStatusCode());
      }
    }
  }

  // DataProvider supplying test cases
  @DataProvider(name = "pathProvider")
  public Object[][] pathProvider() {
    return new Object[][] {
        {"/path/to/resource;param1=value1;param2=value2", "/path/to/resource"}, // with matrix params
        {"/path/to/resource", "/path/to/resource"},                             // no matrix params
        {"", ""},                                                               // empty path
        {";param1=value1/path/to/resource", ""},                                // matrix at beginning
        {"/path;param1=value1;param2=value2/to/resource", "/path"}              // multiple semicolons
    };
  }

  @Test(dataProvider = "pathProvider")
  public void testStripMatrixParams(String input, String expected) {
    assertEquals(AuthProviderUtils.stripMatrixParams(input), expected);
  }

  @Authenticate(AccessType.UPDATE)
  public void methodWithAuthAnnotation() {
  }

  @GET
  public void methodWithGet() {
  }

  @PUT
  public void methodWithPut() {
  }

  @POST
  public void methodWithPost() {
  }

  @DELETE
  public void methodWithDelete() {
  }

  @Authorize(targetType = TargetType.CLUSTER, action = Actions.Cluster.GET_CLUSTER_CONFIG)
  public void methodWithClusterAuthorization() {
  }

  @Authorize(targetType = TargetType.CLUSTER, action = Actions.Cluster.EXECUTE_TASK, tableScopeParam = "tableName")
  public void methodWithClusterAuthorizationAndTableParam(@QueryParam("tableName") String tableName) {
  }

  @Authorize(targetType = TargetType.CLUSTER, action = Actions.Cluster.INGEST_FILE,
      tableScopeParam = "tableNameWithType")
  public void methodWithClusterAuthorizationAndTypedTableParam(
      @QueryParam("tableNameWithType") String tableNameWithType) {
  }

  @Authorize(targetType = TargetType.CLUSTER, action = Actions.Cluster.GET_SCHEMA, tableScopeParam = "schemaName")
  public void methodWithClusterAuthorizationAndSchemaParam(@QueryParam("schemaName") String schemaName) {
  }

  /// Stands in for an endpoint that binds every table-identifying query parameter, so the precedence rules can be
  /// exercised independently of the declaration filter.
  public void methodWithAllTableQueryParams(@QueryParam("tableName") String tableName,
      @QueryParam("tableNameWithType") String tableNameWithType, @QueryParam("schemaName") String schemaName) {
  }

  @Authorize(targetType = TargetType.TABLE, paramName = "tableName", action = Actions.Table.GET_TABLE_CONFIG)
  public void methodWithTableAuthorization(@QueryParam("tableName") String tableName) {
  }

  /// Declares a table target whose parameter the method never binds — a misannotation the resolution must fail closed
  /// on rather than trust the caller for.
  @Authorize(targetType = TargetType.TABLE, paramName = "tableName", action = Actions.Table.GET_TABLE_CONFIG)
  public void methodWithTableAuthorizationAndUnboundParam() {
  }

  @Authorize(targetType = TargetType.TABLE, paramName = "materializedViewTableName",
      action = Actions.Table.GET_TABLE_CONFIG)
  public void methodWithCustomTableParamAuthorization() {
  }

  @Authorize(targetType = TargetType.CLUSTER, action = Actions.Cluster.GET_CLUSTER_CONFIG)
  public void methodWithBeanParam(@BeanParam Object bean) {
  }

  @Authorize(targetType = TargetType.TABLE, paramName = "tableName", action = Actions.Table.GET_TABLE_CONFIG)
  public void methodWithTableAuthorizationAndBeanParam(@BeanParam Object bean) {
  }

  @Authorize(targetType = TargetType.CLUSTER, action = Actions.Cluster.GET_CLUSTER_CONFIG)
  public void methodWithNoParameterAnnotations() {
  }
}
