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
package org.apache.pinot.controller.api.resources;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.google.common.collect.HashBiMap;
import io.swagger.annotations.Api;
import io.swagger.annotations.ApiKeyAuthDefinition;
import io.swagger.annotations.ApiOperation;
import io.swagger.annotations.ApiParam;
import io.swagger.annotations.ApiResponse;
import io.swagger.annotations.ApiResponses;
import io.swagger.annotations.Authorization;
import io.swagger.annotations.SecurityDefinition;
import io.swagger.annotations.SwaggerDefinition;
import java.io.IOException;
import java.net.URI;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import javax.inject.Inject;
import javax.ws.rs.DELETE;
import javax.ws.rs.DefaultValue;
import javax.ws.rs.GET;
import javax.ws.rs.NotFoundException;
import javax.ws.rs.POST;
import javax.ws.rs.PUT;
import javax.ws.rs.Path;
import javax.ws.rs.PathParam;
import javax.ws.rs.Produces;
import javax.ws.rs.QueryParam;
import javax.ws.rs.container.AsyncResponse;
import javax.ws.rs.container.Suspended;
import javax.ws.rs.core.Context;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;
import javax.ws.rs.core.UriInfo;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.hc.client5.http.io.HttpClientConnectionManager;
import org.apache.helix.model.InstanceConfig;
import org.apache.helix.task.TaskPartitionState;
import org.apache.helix.task.TaskState;
import org.apache.pinot.common.exception.TableNotFoundException;
import org.apache.pinot.common.minion.BaseTaskGeneratorInfo;
import org.apache.pinot.common.minion.TaskManagerStatusCache;
import org.apache.pinot.common.utils.DatabaseUtils;
import org.apache.pinot.controller.ControllerConf;
import org.apache.pinot.controller.api.access.AccessType;
import org.apache.pinot.controller.api.access.Authenticate;
import org.apache.pinot.controller.api.exception.ControllerApplicationException;
import org.apache.pinot.controller.api.exception.NoTaskScheduledException;
import org.apache.pinot.controller.api.exception.TaskAlreadyExistsException;
import org.apache.pinot.controller.api.exception.UnknownTaskTypeException;
import org.apache.pinot.controller.helix.core.PinotHelixResourceManager;
import org.apache.pinot.controller.helix.core.minion.PinotHelixTaskResourceManager;
import org.apache.pinot.controller.helix.core.minion.PinotTaskManager;
import org.apache.pinot.controller.helix.core.minion.TaskSchedulingContext;
import org.apache.pinot.controller.helix.core.minion.TaskSchedulingInfo;
import org.apache.pinot.controller.util.CompletionServiceHelper;
import org.apache.pinot.core.auth.Actions;
import org.apache.pinot.core.auth.Authorize;
import org.apache.pinot.core.auth.TargetType;
import org.apache.pinot.core.minion.PinotTaskConfig;
import org.apache.pinot.spi.config.table.TableConfigRedactionUtils;
import org.apache.pinot.spi.config.task.AdhocTaskConfig;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.JsonUtils;
import org.glassfish.grizzly.http.server.Request;
import org.glassfish.jersey.server.ManagedAsync;
import org.quartz.CronTrigger;
import org.quartz.JobDataMap;
import org.quartz.JobDetail;
import org.quartz.JobKey;
import org.quartz.Scheduler;
import org.quartz.SchedulerException;
import org.quartz.SchedulerMetaData;
import org.quartz.SimpleTrigger;
import org.quartz.Trigger;
import org.quartz.impl.matchers.GroupMatcher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static org.apache.pinot.spi.utils.CommonConstants.DATABASE;
import static org.apache.pinot.spi.utils.CommonConstants.DEFAULT_DATABASE;
import static org.apache.pinot.spi.utils.CommonConstants.SWAGGER_AUTHORIZATION_KEY;


/// Task related rest APIs.
///
/// - GET '/tasks/tasktypes': List all task types
/// - GET '/tasks/{taskType}/state': Get the state (task queue state) for the given task type
/// - GET '/tasks/{taskType}/tasks': List all tasks for the given task type
/// - GET '/tasks/{taskType}/taskstates': Get a map from task to task state for the given task type
/// - GET '/tasks/task/{taskName}/state': Get the task state for the given task
/// - GET '/tasks/task/{taskName}/config': Get the task config (a list of child task configs) for the given
///   task
/// - POST '/tasks/schedule': Schedule tasks
/// - POST '/tasks/execute': Execute an adhoc task
/// - PUT '/tasks/{taskType}/cleanup': Clean up finished tasks (COMPLETED, FAILED) for the given task type
/// - PUT '/tasks/{taskType}/stop': Stop all running/pending tasks (as well as the task queue) for the given task
///   type
/// - PUT '/tasks/{taskType}/resume': Resume all stopped tasks (as well as the task queue) for the given task
///   type
/// - DELETE '/tasks/{taskType}': Delete all tasks (as well as the task queue) for the given task type
@Api(tags = Constants.TASK_TAG, authorizations = {
    @Authorization(value = SWAGGER_AUTHORIZATION_KEY),
    @Authorization(value = DATABASE)
})
@SwaggerDefinition(securityDefinition = @SecurityDefinition(apiKeyAuthDefinitions = {
    @ApiKeyAuthDefinition(name = HttpHeaders.AUTHORIZATION, in = ApiKeyAuthDefinition.ApiKeyLocation.HEADER,
        key = SWAGGER_AUTHORIZATION_KEY,
        description = "The format of the key is  ```\"Basic <token>\" or \"Bearer <token>\"```"),
    @ApiKeyAuthDefinition(name = DATABASE, in = ApiKeyAuthDefinition.ApiKeyLocation.HEADER, key = DATABASE,
        description = "Database context passed through http header. If no context is provided 'default' database "
            + "context will be considered.")
}))
@Path("/")
public class PinotTaskRestletResource {
  public static final Logger LOGGER = LoggerFactory.getLogger(PinotTaskRestletResource.class);

  private static final String TASK_QUEUE_STATE_STOP = "STOP";
  private static final String TASK_QUEUE_STATE_RESUME = "RESUME";
  public static final String GENERATION_ERRORS_KEY = "generationErrors";
  public static final String SCHEDULING_ERRORS_KEY = "schedulingErrors";

  @Inject
  PinotHelixTaskResourceManager _pinotHelixTaskResourceManager;

  @Inject
  PinotTaskManager _pinotTaskManager;

  @Inject
  TaskManagerStatusCache _taskManagerStatusCache;

  @Inject
  PinotHelixResourceManager _pinotHelixResourceManager;

  @Inject
  Executor _executor;

  @Inject
  HttpClientConnectionManager _connectionManager;

  @Inject
  ControllerConf _controllerConf;

  @Context
  private UriInfo _uriInfo;

  @Authenticate(AccessType.READ)
  @GET
  @Path("/tasks/tasktypes")
  @Authorize(targetType = TargetType.CLUSTER, action = Actions.Cluster.GET_TASK)
  @Produces(MediaType.APPLICATION_JSON)
  @ApiOperation("List all task types")
  @ManagedAsync
  public void listTaskTypes(@Suspended AsyncResponse asyncResponse) {
    try {
      Set<String> taskTypes = _pinotHelixTaskResourceManager.getTaskTypes();
      asyncResponse.resume(taskTypes);
    } catch (Exception e) {
      asyncResponse.resume(e);
    }
  }

  @Authenticate(AccessType.READ)
  @GET
  @Path("/tasks/summary")
  @Authorize(targetType = TargetType.CLUSTER, action = Actions.Cluster.GET_TASK)
  @Produces(MediaType.APPLICATION_JSON)
  @ApiOperation("Get summary of all tasks across all task types, grouped by tenant. "
      + "Optionally filter by server tenant name to get tasks for a specific tenant only.")
  @ManagedAsync
  public void getTasksSummary(
      @ApiParam(value = "Server tenant name to filter tasks. If not specified, returns all tenants grouped.")
      @QueryParam("tenant") @Nullable String tenantName,
      @Suspended AsyncResponse asyncResponse) {
    try {
      PinotHelixTaskResourceManager.TaskSummaryResponse response =
          _pinotHelixTaskResourceManager.getTasksSummary(tenantName);
      asyncResponse.resume(response);
    } catch (Exception e) {
      asyncResponse.resume(e);
    }
  }

  @Authenticate(AccessType.READ)
  @GET
  @Path("/tasks/{taskType}/state")
  @Authorize(targetType = TargetType.CLUSTER, action = Actions.Cluster.GET_TASK)
  @Produces(MediaType.APPLICATION_JSON)
  @ApiOperation("Get the state (task queue state) for the given task type")
  @ManagedAsync
  public void getTaskQueueState(
      @ApiParam(value = "Task type", required = true) @PathParam("taskType") String taskType,
      @Suspended AsyncResponse asyncResponse) {
    try {
      TaskState state = _pinotHelixTaskResourceManager.getTaskQueueState(taskType);
      asyncResponse.resume(state);
    } catch (Exception e) {
      asyncResponse.resume(e);
    }
  }

  @Authenticate(AccessType.READ)
  @GET
  @Path("/tasks/{taskType}/tasks")
  @Authorize(targetType = TargetType.CLUSTER, action = Actions.Cluster.GET_TASK)
  @Produces(MediaType.APPLICATION_JSON)
  @ApiOperation("List all tasks for the given task type")
  @ManagedAsync
  public void getTasks(@ApiParam(value = "Task type", required = true) @PathParam("taskType") String taskType,
      @Suspended AsyncResponse asyncResponse) {
    try {
      Set<String> tasks = _pinotHelixTaskResourceManager.getTasks(taskType);
      if (tasks == null) {
        throw new NotFoundException("No tasks found for task type: " + taskType);
      }
      asyncResponse.resume(tasks);
    } catch (Exception e) {
      asyncResponse.resume(e);
    }
  }

  @Authenticate(AccessType.READ)
  @GET
  @Path("/tasks/{taskType}/tasks/count")
  @Authorize(targetType = TargetType.CLUSTER, action = Actions.Cluster.GET_TASK_COUNT)
  @Produces(MediaType.APPLICATION_JSON)
  @ApiOperation("Count of all tasks for the given task type")
  @ManagedAsync
  public void getTasksCount(@ApiParam(value = "Task type", required = true) @PathParam("taskType") String taskType,
      @Suspended AsyncResponse asyncResponse) {
    try {
      int count = _pinotHelixTaskResourceManager.getTasks(taskType).size();
      asyncResponse.resume(count);
    } catch (Exception e) {
      asyncResponse.resume(e);
    }
  }

  @Authenticate(AccessType.READ)
  @GET
  @Path("/tasks/{taskType}/{tableNameWithType}/state")
  @Authorize(targetType = TargetType.CLUSTER, action = Actions.Cluster.GET_TASK, tableScopeParam = "tableNameWithType")
  @Produces(MediaType.APPLICATION_JSON)
  @ApiOperation("List all tasks for the given task type")
  @ManagedAsync
  public void getTaskStatesByTable(
      @ApiParam(value = "Task type", required = true) @PathParam("taskType") String taskType,
      @ApiParam(value = "Table name with type", required = true) @PathParam("tableNameWithType")
      String tableNameWithType, @Context HttpHeaders headers, @Suspended AsyncResponse asyncResponse) {
    try {
      String translatedTableName = DatabaseUtils.translateTableName(tableNameWithType, headers);
      Map<String, TaskState> states =
          _pinotHelixTaskResourceManager.getTaskStatesByTable(taskType, translatedTableName);
      asyncResponse.resume(states);
    } catch (Exception e) {
      asyncResponse.resume(e);
    }
  }

  @Authenticate(AccessType.READ)
  @GET
  @Path("/tasks/{taskType}/{tableNameWithType}/metadata")
  @Authorize(targetType = TargetType.CLUSTER, action = Actions.Cluster.GET_TASK, tableScopeParam = "tableNameWithType")
  @Produces(MediaType.APPLICATION_JSON)
  @ApiOperation("Get task metadata for the given task type and table")
  public String getTaskMetadataByTable(
      @ApiParam(value = "Task type", required = true) @PathParam("taskType") String taskType,
      @ApiParam(value = "Table name with type", required = true) @PathParam("tableNameWithType")
      String tableNameWithType, @Context HttpHeaders headers) {
    try {
      tableNameWithType = DatabaseUtils.translateTableName(tableNameWithType, headers);
      return _pinotHelixTaskResourceManager.getTaskMetadataByTable(taskType, tableNameWithType);
    } catch (JsonProcessingException e) {
      throw new ControllerApplicationException(LOGGER, String
          .format("Failed to format task metadata into Json for task type: %s from table: %s. Reason: %s", taskType,
              tableNameWithType, e.getMessage()), Response.Status.INTERNAL_SERVER_ERROR, e);
    }
  }

  @DELETE
  @Path("/tasks/{taskType}/{tableNameWithType}/metadata")
  @Authenticate(AccessType.DELETE)
  @Authorize(targetType = TargetType.CLUSTER, action = Actions.Cluster.DELETE_TASK,
      tableScopeParam = "tableNameWithType")
  @Produces(MediaType.APPLICATION_JSON)
  @ApiOperation("Delete task metadata for the given task type and table")
  public SuccessResponse deleteTaskMetadataByTable(
      @ApiParam(value = "Task type", required = true) @PathParam("taskType") String taskType,
      @ApiParam(value = "Table name with type", required = true) @PathParam("tableNameWithType")
      String tableNameWithType, @Context HttpHeaders headers) {
    tableNameWithType = DatabaseUtils.translateTableName(tableNameWithType, headers);
    _pinotHelixTaskResourceManager.deleteTaskMetadataByTable(taskType, tableNameWithType);
    return new SuccessResponse(
        String.format("Successfully deleted metadata for task type: %s from table: %s", taskType,
            tableNameWithType));
  }

  @Authenticate(AccessType.READ)
  @GET
  @Path("/tasks/{taskType}/taskcounts")
  @Authorize(targetType = TargetType.CLUSTER, action = Actions.Cluster.GET_TASK)
  @Produces(MediaType.APPLICATION_JSON)
  @ApiOperation("Fetch count of sub-tasks for each of the tasks for the given task type")
  @ManagedAsync
  public void getTaskCounts(
      @ApiParam(value = "Task type", required = true) @PathParam("taskType") String taskType,
      @ApiParam(value = "Task state(s) to filter by. Can be single state or comma-separated multiple states "
          + "(NOT_STARTED, IN_PROGRESS, STOPPED, STOPPING, FAILED, COMPLETED, ABORTED, TIMED_OUT, TIMING_OUT, "
          + "FAILING). Example: 'IN_PROGRESS' or 'IN_PROGRESS,FAILED,STOPPING'")
      @QueryParam("state") @Nullable String state,
      @ApiParam(value = "Table name with type (e.g., 'myTable_OFFLINE') to filter tasks by table. "
          + "Only tasks that have subtasks for this table will be returned.")
      @QueryParam("table") @Nullable String table, @Context HttpHeaders headers,
      @Suspended AsyncResponse asyncResponse) {
    try {
      String tableNameWithType = table != null ? DatabaseUtils.translateTableName(table, headers) : null;
      Map<String, PinotHelixTaskResourceManager.TaskCount> counts;
      if (StringUtils.isNotEmpty(state) || StringUtils.isNotEmpty(tableNameWithType)) {
        counts = _pinotHelixTaskResourceManager.getTaskCounts(taskType, state, tableNameWithType);
      } else {
        counts = _pinotHelixTaskResourceManager.getTaskCounts(taskType);
      }
      asyncResponse.resume(counts);
    } catch (Exception e) {
      asyncResponse.resume(e);
    }
  }

  /// Returns the task config as REST responses display it. Task configs are derived from table configs and copy the
  /// same credentials out of them (filesystem properties, auth tokens, connection strings), so they get the table
  /// config display policy. The stored task config is left untouched for the minions that execute it.
  private static PinotTaskConfig redactTaskConfig(PinotTaskConfig taskConfig) {
    return new PinotTaskConfig(taskConfig.getTaskType(),
        TableConfigRedactionUtils.redactProperties(taskConfig.getConfigs()));
  }

  /// Applies [#redactTaskConfig] to every subtask config carried by a debug response.
  private static void redactTaskConfigs(@Nullable PinotHelixTaskResourceManager.TaskDebugInfo debugInfo) {
    if (debugInfo == null || debugInfo.getSubtaskInfos() == null) {
      return;
    }
    for (PinotHelixTaskResourceManager.SubtaskDebugInfo subtaskInfo : debugInfo.getSubtaskInfos()) {
      PinotTaskConfig taskConfig = subtaskInfo.getTaskConfig();
      if (taskConfig != null) {
        subtaskInfo.setTaskConfig(redactTaskConfig(taskConfig));
      }
    }
  }

  @Authenticate(AccessType.READ)
  @GET
  @Path("/tasks/{taskType}/debug")
  @Authorize(targetType = TargetType.CLUSTER, action = Actions.Cluster.DEBUG_TASK)
  @Produces(MediaType.APPLICATION_JSON)
  @ApiOperation("Fetch information for all the tasks for the given task type")
  @ManagedAsync
  public void getTasksDebugInfo(
      @ApiParam(value = "Task type", required = true) @PathParam("taskType") String taskType,
      @ApiParam(value = "verbosity (Prints information for all the tasks for the given task type."
          + "By default, only prints subtask details for running and error tasks. "
          + "Value of > 0 prints subtask details for all tasks)")
      @DefaultValue("0") @QueryParam("verbosity") int verbosity,
      @Suspended AsyncResponse asyncResponse) {
    try {
      Map<String, PinotHelixTaskResourceManager.TaskDebugInfo> debugInfo =
          _pinotHelixTaskResourceManager.getTasksDebugInfo(taskType, verbosity);
      debugInfo.values().forEach(PinotTaskRestletResource::redactTaskConfigs);
      asyncResponse.resume(debugInfo);
    } catch (Exception e) {
      asyncResponse.resume(e);
    }
  }

  @Authenticate(AccessType.READ)
  @GET
  @Path("/tasks/{taskType}/{tableNameWithType}/debug")
  @Authorize(targetType = TargetType.CLUSTER, action = Actions.Cluster.DEBUG_TASK,
      tableScopeParam = "tableNameWithType")
  @Produces(MediaType.APPLICATION_JSON)
  @ApiOperation("Fetch information for all the tasks for the given task type and table")
  @ManagedAsync
  public void getTasksDebugInfo(
      @ApiParam(value = "Task type", required = true) @PathParam("taskType") String taskType,
      @ApiParam(value = "Table name with type", required = true) @PathParam("tableNameWithType")
      String tableNameWithType,
      @ApiParam(value = "verbosity (Prints information for all the tasks for the given task type and table."
          + "By default, only prints subtask details for running and error tasks. "
          + "Value of > 0 prints subtask details for all tasks)")
      @DefaultValue("0") @QueryParam("verbosity") int verbosity, @Context HttpHeaders headers,
      @Suspended AsyncResponse asyncResponse) {
    try {
      String translatedTableName = DatabaseUtils.translateTableName(tableNameWithType, headers);
      Map<String, PinotHelixTaskResourceManager.TaskDebugInfo> debugInfo =
          _pinotHelixTaskResourceManager.getTasksDebugInfoByTable(taskType, translatedTableName, verbosity);
      debugInfo.values().forEach(PinotTaskRestletResource::redactTaskConfigs);
      asyncResponse.resume(debugInfo);
    } catch (Exception e) {
      asyncResponse.resume(e);
    }
  }

  @Authenticate(AccessType.READ)
  @GET
  @Produces(MediaType.APPLICATION_JSON)
  @Path("/tasks/generator/{tableNameWithType}/{taskType}/debug")
  @Authorize(targetType = TargetType.CLUSTER, action = Actions.Cluster.GET_TASK, tableScopeParam = "tableNameWithType")
  @ApiOperation("Fetch task generation information for the recent runs of the given task for the given table")
  @ManagedAsync
  public void getTaskGenerationDebugInfo(
      @ApiParam(value = "Task type", required = true) @PathParam("taskType") String taskType,
      @ApiParam(value = "Table name with type", required = true) @PathParam("tableNameWithType")
      String tableNameWithType,
      @ApiParam(value = "Whether to only lookup local cache for logs", defaultValue = "false") @QueryParam("localOnly")
      boolean localOnly, @Context HttpHeaders httpHeaders, @Suspended AsyncResponse asyncResponse) {
    try {
      String result = getTaskGenerationDebugInfoSync(taskType, tableNameWithType, localOnly, httpHeaders);
      asyncResponse.resume(result);
    } catch (Exception e) {
      asyncResponse.resume(e);
    }
  }

  private String getTaskGenerationDebugInfoSync(String taskType, String tableNameWithType, boolean localOnly,
      HttpHeaders httpHeaders)
      throws JsonProcessingException {
    String translatedTableName = DatabaseUtils.translateTableName(tableNameWithType, httpHeaders);
    if (localOnly) {
      BaseTaskGeneratorInfo taskGeneratorMostRecentRunInfo =
          _taskManagerStatusCache.fetchTaskGeneratorInfo(translatedTableName, taskType);
      if (taskGeneratorMostRecentRunInfo == null) {
        throw new ControllerApplicationException(LOGGER, "Task generation information not found",
            Response.Status.NOT_FOUND);
      }
      return JsonUtils.objectToString(taskGeneratorMostRecentRunInfo);
    }

    // Call all controllers
    List<InstanceConfig> controllers = _pinotHelixResourceManager.getAllControllerInstanceConfigs();
    // Relying on original schema that was used to query the controller
    URI uri = _uriInfo.getRequestUri();
    String scheme = uri.getScheme();
    String finalTableNameWithType = translatedTableName;
    List<String> controllerUrls = controllers.stream().map(controller -> String
        .format("%s://%s:%d/tasks/generator/%s/%s/debug?localOnly=true", scheme, controller.getHostName(),
            Integer.parseInt(controller.getPort()), finalTableNameWithType, taskType)).collect(Collectors.toList());

    CompletionServiceHelper completionServiceHelper =
        new CompletionServiceHelper(_executor, _connectionManager, HashBiMap.create(0));
    Map<String, String> requestHeaders = new HashMap<>();
    httpHeaders.getRequestHeaders().keySet().forEach(header -> {
      requestHeaders.put(header, httpHeaders.getHeaderString(header));
    });
    LOGGER.debug("Getting task generation info with controllerUrls: {}", controllerUrls);
    CompletionServiceHelper.CompletionServiceResponse serviceResponse =
        completionServiceHelper.doMultiGetRequest(controllerUrls, null, true, requestHeaders, 10000);

    List<JsonNode> result = new ArrayList<>();
    serviceResponse._httpResponses.values().forEach(resp -> {
      try {
        result.add(JsonUtils.stringToJsonNode(resp));
      } catch (IOException e) {
        LOGGER.error("Failed to parse controller response {}", resp, e);
      }
    });

    return JsonUtils.objectToString(result);
  }

  @Authenticate(AccessType.READ)
  @GET
  @Path("/tasks/task/{taskName}/debug")
  @Authorize(targetType = TargetType.CLUSTER, action = Actions.Cluster.DEBUG_TASK)
  @Produces(MediaType.APPLICATION_JSON)
  @ApiOperation("Fetch information for the given task name")
  @ManagedAsync
  public void getTaskDebugInfo(
      @ApiParam(value = "Task name", required = true) @PathParam("taskName") String taskName,
      @ApiParam(value = "verbosity (Prints information for the given task name."
          + "By default, only prints subtask details for running and error tasks. "
          + "Value of > 0 prints subtask details for all tasks)")
      @DefaultValue("0") @QueryParam("verbosity") int verbosity,
      @ApiParam(value = "Table name with type (e.g., 'myTable_OFFLINE') to filter subtasks by table. "
          + "Only subtasks for this table will be returned.")
      @QueryParam("tableName") @Nullable String tableNameWithType, @Context HttpHeaders httpHeaders,
      @Suspended AsyncResponse asyncResponse) {
    try {
      String translatedTableName = tableNameWithType != null
          ? DatabaseUtils.translateTableName(tableNameWithType, httpHeaders)
          : null;
      PinotHelixTaskResourceManager.TaskDebugInfo debugInfo =
          _pinotHelixTaskResourceManager.getTaskDebugInfo(taskName, translatedTableName, verbosity);
      redactTaskConfigs(debugInfo);
      asyncResponse.resume(debugInfo);
    } catch (Exception e) {
      asyncResponse.resume(e);
    }
  }

  @Authenticate(AccessType.READ)
  @GET
  @Path("/tasks/{taskType}/taskstates")
  @Authorize(targetType = TargetType.CLUSTER, action = Actions.Cluster.GET_TASK)
  @Produces(MediaType.APPLICATION_JSON)
  @ApiOperation("Get a map from task to task state for the given task type")
  @ManagedAsync
  public void getTaskStates(
      @ApiParam(value = "Task type", required = true) @PathParam("taskType") String taskType,
      @Suspended AsyncResponse asyncResponse) {
    try {
      Map<String, TaskState> states = _pinotHelixTaskResourceManager.getTaskStates(taskType);
      asyncResponse.resume(states);
    } catch (Exception e) {
      asyncResponse.resume(e);
    }
  }

  @Authenticate(AccessType.READ)
  @GET
  @Path("/tasks/task/{taskName}/state")
  @Authorize(targetType = TargetType.CLUSTER, action = Actions.Cluster.GET_TASK)
  @Produces(MediaType.APPLICATION_JSON)
  @ApiOperation("Get the task state for the given task")
  @ManagedAsync
  public void getTaskState(
      @ApiParam(value = "Task name", required = true) @PathParam("taskName") String taskName,
      @Suspended AsyncResponse asyncResponse) {
    try {
      TaskState state = _pinotHelixTaskResourceManager.getTaskState(taskName);
      asyncResponse.resume(state);
    } catch (Exception e) {
      asyncResponse.resume(e);
    }
  }

  @Authenticate(AccessType.READ)
  @GET
  @Path("/tasks/subtask/{taskName}/state")
  @Authorize(targetType = TargetType.CLUSTER, action = Actions.Cluster.GET_TASK)
  @Produces(MediaType.APPLICATION_JSON)
  @ApiOperation("Get the states of all the sub tasks for the given task")
  @ManagedAsync
  public void getSubtaskStates(
      @ApiParam(value = "Task name", required = true) @PathParam("taskName") String taskName,
      @Suspended AsyncResponse asyncResponse) {
    try {
      Map<String, TaskPartitionState> states = _pinotHelixTaskResourceManager.getSubtaskStates(taskName);
      asyncResponse.resume(states);
    } catch (Exception e) {
      asyncResponse.resume(e);
    }
  }

  @Authenticate(AccessType.READ)
  @GET
  @Path("/tasks/task/{taskName}/config")
  @Authorize(targetType = TargetType.CLUSTER, action = Actions.Cluster.GET_TASK)
  @Produces(MediaType.APPLICATION_JSON)
  @ApiOperation("Get the task config (a list of child task configs) for the given task")
  @ManagedAsync
  public void getTaskConfigs(
      @ApiParam(value = "Task name", required = true) @PathParam("taskName") String taskName,
      @Suspended AsyncResponse asyncResponse) {
    try {
      List<PinotTaskConfig> configs = new ArrayList<>();
      for (PinotTaskConfig config : _pinotHelixTaskResourceManager.getSubtaskConfigs(taskName)) {
        configs.add(redactTaskConfig(config));
      }
      asyncResponse.resume(configs);
    } catch (Exception e) {
      asyncResponse.resume(e);
    }
  }

  @Authenticate(AccessType.READ)
  @GET
  @Path("/tasks/task/{taskName}/runtime/config")
  @Authorize(targetType = TargetType.CLUSTER, action = Actions.Cluster.GET_TASK)
  @Produces(MediaType.APPLICATION_JSON)
  @ApiOperation("Get the task runtime config for the given task")
  @ManagedAsync
  public void getTaskConfig(
      @ApiParam(value = "Task name", required = true) @PathParam("taskName") String taskName,
      @Suspended AsyncResponse asyncResponse) {
    try {
      Map<String, String> config = _pinotHelixTaskResourceManager.getTaskRuntimeConfig(taskName);
      asyncResponse.resume(config);
    } catch (Exception e) {
      asyncResponse.resume(e);
    }
  }

  @Authenticate(AccessType.READ)
  @GET
  @Path("/tasks/subtask/{taskName}/config")
  @Authorize(targetType = TargetType.CLUSTER, action = Actions.Cluster.GET_TASK)
  @Produces(MediaType.APPLICATION_JSON)
  @ApiOperation("Get the configs of specified sub tasks for the given task")
  @ManagedAsync
  public void getSubtaskConfigs(
      @ApiParam(value = "Task name", required = true) @PathParam("taskName") String taskName,
      @ApiParam(value = "Sub task names separated by comma") @QueryParam("subtaskNames") @Nullable
      String subtaskNames,
      @Suspended AsyncResponse asyncResponse) {
    try {
      Map<String, PinotTaskConfig> configs = new HashMap<>();
      _pinotHelixTaskResourceManager.getSubtaskConfigs(taskName, subtaskNames)
          .forEach((subtaskName, config) -> configs.put(subtaskName, redactTaskConfig(config)));
      asyncResponse.resume(configs);
    } catch (Exception e) {
      asyncResponse.resume(e);
    }
  }

  @Authenticate(AccessType.READ)
  @GET
  @Path("/tasks/subtask/{taskName}/progress")
  @Authorize(targetType = TargetType.CLUSTER, action = Actions.Cluster.GET_TASK)
  @Produces(MediaType.APPLICATION_JSON)
  @ApiOperation("Get progress of specified sub tasks for the given task tracked by minion worker in memory")
  @ManagedAsync
  public void getSubtaskProgress(@Context HttpHeaders httpHeaders,
      @ApiParam(value = "Task name", required = true) @PathParam("taskName") String taskName,
      @ApiParam(value = "Sub task names separated by comma") @QueryParam("subtaskNames") @Nullable
      String subtaskNames,
      @Suspended AsyncResponse asyncResponse) {
    try {
      String progress = getSubtaskProgressSync(httpHeaders, taskName, subtaskNames);
      asyncResponse.resume(progress);
    } catch (Exception e) {
      asyncResponse.resume(e);
    }
  }

  private String getSubtaskProgressSync(HttpHeaders httpHeaders, String taskName,
      @Nullable String subtaskNames)
      throws Exception {
    // Relying on original schema that was used to query the controller
    String scheme = _uriInfo.getRequestUri().getScheme();
    List<InstanceConfig> workers = _pinotHelixResourceManager.getAllMinionInstanceConfigs();
    Map<String, String> workerEndpoints = new HashMap<>();
    for (InstanceConfig worker : workers) {
      workerEndpoints.put(worker.getId(),
          String.format("%s://%s:%d", scheme, worker.getHostName(), Integer.parseInt(worker.getPort())));
    }
    Map<String, String> requestHeaders = new HashMap<>();
    httpHeaders.getRequestHeaders().keySet().forEach(header -> {
      requestHeaders.put(header, httpHeaders.getHeaderString(header));
    });
    int timeoutMs = _controllerConf.getMinionAdminRequestTimeoutSeconds() * 1000;
    try {
      Map<String, Object> progress = _pinotHelixTaskResourceManager
          .getSubtaskProgress(taskName, subtaskNames, _executor, _connectionManager, workerEndpoints, requestHeaders,
              timeoutMs);
      return JsonUtils.objectToString(progress);
    } catch (UnknownTaskTypeException | NoTaskScheduledException e) {
      throw new ControllerApplicationException(LOGGER, "Not task with name: " + taskName, Response.Status.NOT_FOUND, e);
    } catch (Exception e) {
      throw new ControllerApplicationException(LOGGER, String
          .format("Failed to get worker side progress for task: %s due to error: %s", taskName,
              ExceptionUtils.getStackTrace(e)), Response.Status.INTERNAL_SERVER_ERROR, e);
    }
  }

  @Authenticate(AccessType.READ)
  @GET
  @Path("/tasks/subtask/workers/progress")
  @Authorize(targetType = TargetType.CLUSTER, action = Actions.Cluster.GET_TASK)
  @Produces(MediaType.APPLICATION_JSON)
  @ApiOperation("Get progress of all subtasks with specified state tracked by minion worker in memory")
  @ApiResponses(value = {
      @ApiResponse(code = 200, message = "Success"), @ApiResponse(code = 500, message = "Internal server error")
  })
  @ManagedAsync
  public void getSubtaskOnWorkerProgress(@Context HttpHeaders httpHeaders,
      @ApiParam(value = "Subtask state (UNKNOWN,IN_PROGRESS,SUCCEEDED,CANCELLED,ERROR)", required = true)
      @QueryParam("subTaskState") String subTaskState,
      @ApiParam(value = "Minion worker IDs separated by comma") @QueryParam("minionWorkerIds") @Nullable
      String minionWorkerIds,
      @Suspended AsyncResponse asyncResponse) {
    try {
      String progress = getSubtaskOnWorkerProgressSync(httpHeaders, subTaskState, minionWorkerIds);
      asyncResponse.resume(progress);
    } catch (Exception e) {
      asyncResponse.resume(e);
    }
  }

  private String getSubtaskOnWorkerProgressSync(HttpHeaders httpHeaders, String subTaskState,
      @Nullable String minionWorkerIds)
      throws Exception {
    Set<String> selectedMinionWorkers = new HashSet<>();
    if (StringUtils.isNotEmpty(minionWorkerIds)) {
      selectedMinionWorkers.addAll(
          Arrays.stream(StringUtils.split(minionWorkerIds, ',')).map(String::trim).collect(Collectors.toList()));
    }
    // Relying on original schema that was used to query the controller
    String scheme = _uriInfo.getRequestUri().getScheme();
    List<InstanceConfig> allMinionWorkerInstanceConfigs = _pinotHelixResourceManager.getAllMinionInstanceConfigs();
    Map<String, String> selectedMinionWorkerEndpoints = new HashMap<>();
    for (InstanceConfig worker : allMinionWorkerInstanceConfigs) {
      if (selectedMinionWorkers.isEmpty() || selectedMinionWorkers.contains(worker.getId())) {
        selectedMinionWorkerEndpoints.put(worker.getId(),
            String.format("%s://%s:%d", scheme, worker.getHostName(), Integer.parseInt(worker.getPort())));
      }
    }
    Map<String, String> requestHeaders = new HashMap<>();
    httpHeaders.getRequestHeaders().keySet().forEach(header ->
        requestHeaders.put(header, httpHeaders.getHeaderString(header)));
    int timeoutMs = _controllerConf.getMinionAdminRequestTimeoutSeconds() * 1000;
    try {
      Map<String, Object> minionWorkerIdSubtaskProgressMap =
          _pinotHelixTaskResourceManager.getSubtaskOnWorkerProgress(subTaskState, _executor, _connectionManager,
              selectedMinionWorkerEndpoints, requestHeaders, timeoutMs);
      return JsonUtils.objectToString(minionWorkerIdSubtaskProgressMap);
    } catch (Exception e) {
      throw new ControllerApplicationException(LOGGER,
          String.format("Failed to get minion worker side progress for subtasks with state %s due to error: %s",
              subTaskState, ExceptionUtils.getStackTrace(e)), Response.Status.INTERNAL_SERVER_ERROR, e);
    }
  }

  @Authenticate(AccessType.READ)
  @GET
  @Path("/tasks/scheduler/information")
  @Authorize(targetType = TargetType.CLUSTER, action = Actions.Cluster.GET_SCHEDULER_INFO)
  @Produces(MediaType.APPLICATION_JSON)
  @ApiOperation("Fetch cron scheduler information")
  public Map<String, Object> getCronSchedulerInformation()
      throws SchedulerException {
    Scheduler scheduler = _pinotTaskManager.getScheduler();
    if (scheduler == null) {
      throw new NotFoundException("Task scheduler is disabled");
    }
    SchedulerMetaData metaData = scheduler.getMetaData();
    Map<String, Object> schedulerMetaData = new HashMap<>();
    schedulerMetaData.put("Version", metaData.getVersion());
    schedulerMetaData.put("SchedulerName", metaData.getSchedulerName());
    schedulerMetaData.put("SchedulerInstanceId", metaData.getSchedulerInstanceId());
    schedulerMetaData.put("getThreadPoolClass", metaData.getThreadPoolClass());
    schedulerMetaData.put("getThreadPoolSize", metaData.getThreadPoolSize());
    schedulerMetaData.put("SchedulerClass", metaData.getSchedulerClass());
    schedulerMetaData.put("Clustered", metaData.isJobStoreClustered());
    schedulerMetaData.put("JobStoreClass", metaData.getJobStoreClass());
    schedulerMetaData.put("NumberOfJobsExecuted", metaData.getNumberOfJobsExecuted());
    schedulerMetaData.put("InStandbyMode", metaData.isInStandbyMode());
    schedulerMetaData.put("RunningSince", metaData.getRunningSince());
    List<Map> jobDetails = new ArrayList<>();
    for (String groupName : scheduler.getJobGroupNames()) {
      for (JobKey jobKey : scheduler.getJobKeys(GroupMatcher.jobGroupEquals(groupName))) {
        Map<String, Object> jobMap = new HashMap<>();
        List<Trigger> triggers = (List<Trigger>) scheduler.getTriggersOfJob(jobKey);
        jobMap.put("JobKey", jobKey);
        jobMap.put("NextFireTime", triggers.get(0).getNextFireTime());
        jobMap.put("PreviousFireTime", triggers.get(0).getPreviousFireTime());
        jobDetails.add(jobMap);
      }
    }
    schedulerMetaData.put("JobDetails", jobDetails);
    return schedulerMetaData;
  }

  @Authenticate(AccessType.READ)
  @GET
  @Path("/tasks/scheduler/jobKeys")
  @Authorize(targetType = TargetType.CLUSTER, action = Actions.Cluster.GET_SCHEDULER_INFO)
  @Produces(MediaType.APPLICATION_JSON)
  @ApiOperation("Fetch cron scheduler job keys")
  public List<JobKey> getCronSchedulerJobKeys()
      throws SchedulerException {
    Scheduler scheduler = _pinotTaskManager.getScheduler();
    if (scheduler == null) {
      throw new NotFoundException("Task scheduler is disabled");
    }
    List<JobKey> jobKeys = new ArrayList<>();
    for (String group : scheduler.getTriggerGroupNames()) {
      jobKeys.addAll(scheduler.getJobKeys(GroupMatcher.groupEquals(group)));
    }
    return jobKeys;
  }

  @Authenticate(AccessType.READ)
  @GET
  @Path("/tasks/scheduler/jobDetails")
  @Authorize(targetType = TargetType.TABLE, paramName = "tableName", action = Actions.Table.GET_SCHEDULER_JOB_DETAILS)
  @Produces(MediaType.APPLICATION_JSON)
  @ApiOperation("Fetch job details for table tasks")
  public Map<String, Object> getCronSchedulerJobDetails(
      @ApiParam(value = "Table name (with type suffix)", required = true) @QueryParam("tableName") String tableName,
      @ApiParam(value = "Task type") @QueryParam("taskType") String taskType, @Context HttpHeaders headers)
      throws SchedulerException {
    Scheduler scheduler = _pinotTaskManager.getScheduler();
    if (scheduler == null) {
      throw new NotFoundException("Task scheduler is disabled");
    }
    tableName = DatabaseUtils.translateTableName(tableName, headers);
    JobKey jobKey = JobKey.jobKey(tableName, taskType);
    if (!scheduler.checkExists(jobKey)) {
      throw new NotFoundException(
          "Unable to find job detail for table name - " + tableName + ", task type - " + taskType);
    }
    JobDetail schedulerJobDetail = scheduler.getJobDetail(jobKey);
    Map<String, Object> jobDetail = new HashMap<>();
    jobDetail.put("JobKey", schedulerJobDetail.getKey());
    jobDetail.put("Description", schedulerJobDetail.getDescription());
    jobDetail.put("JobClass", schedulerJobDetail.getJobClass());
    JobDataMap jobData = schedulerJobDetail.getJobDataMap();
    Map<String, String> jobDataMap = new HashMap<>();
    for (String key : jobData.getKeys()) {
      jobDataMap.put(key, jobData.get(key).toString());
    }
    jobDetail.put("JobDataMap", jobDataMap);
    List<? extends Trigger> triggers = scheduler.getTriggersOfJob(jobKey);
    List<Map> triggerMaps = new ArrayList<>();
    if (!triggers.isEmpty()) {
      for (Trigger trigger : triggers) {
        Map<String, Object> triggerMap = new HashMap<>();
        if (trigger instanceof SimpleTrigger) {
          SimpleTrigger simpleTrigger = (SimpleTrigger) trigger;
          triggerMap.put("TriggerType", SimpleTrigger.class.getSimpleName());
          triggerMap.put("RepeatInterval", simpleTrigger.getRepeatInterval());
          triggerMap.put("RepeatCount", simpleTrigger.getRepeatCount());
          triggerMap.put("TimesTriggered", simpleTrigger.getTimesTriggered());
          triggerMap.put("NextFireTime", simpleTrigger.getNextFireTime());
          triggerMap.put("PreviousFireTime", simpleTrigger.getPreviousFireTime());
        } else if (trigger instanceof CronTrigger) {
          CronTrigger cronTrigger = (CronTrigger) trigger;
          triggerMap.put("TriggerType", CronTrigger.class.getSimpleName());
          triggerMap.put("TimeZone", cronTrigger.getTimeZone());
          triggerMap.put("CronExpression", cronTrigger.getCronExpression());
          triggerMap.put("ExpressionSummary", cronTrigger.getExpressionSummary());
          triggerMap.put("NextFireTime", cronTrigger.getNextFireTime());
          triggerMap.put("PreviousFireTime", cronTrigger.getPreviousFireTime());
        }
        triggerMaps.add(triggerMap);
      }
    }
    jobDetail.put("Triggers", triggerMaps);
    return jobDetail;
  }

  @POST
  @Path("/tasks/schedule")
  @Authorize(targetType = TargetType.CLUSTER, action = Actions.Cluster.CREATE_TASK, tableScopeParam = "tableName")
  @Produces(MediaType.APPLICATION_JSON)
  @Authenticate(AccessType.UPDATE)
  @ApiOperation("Schedule tasks and return a map from task type to task name scheduled; a task type that created "
      + "no task is left out. If the taskType param is omitted, "
      + "schedules all tasks. If table name is missing, schedules tasks for all tables in the database. If database "
      + "is missing in headers, uses default.")
  @ManagedAsync
  public void scheduleTasks(
      @ApiParam(value = "Task type. If missing, schedules all tasks.") @QueryParam("taskType") @Nullable
      String taskType,
      @ApiParam(value = "Table name (with type suffix). If missing, schedules tasks for all tables in the database.")
      @QueryParam("tableName") @Nullable String tableName,
      @ApiParam(value = "Minion Instance tag to schedule the task explicitly on") @QueryParam("minionInstanceTag")
      @Nullable String minionInstanceTag, @Context HttpHeaders headers, @Suspended AsyncResponse asyncResponse) {
    try {
      String database = headers != null ? headers.getHeaderString(DATABASE) : DEFAULT_DATABASE;
      Map<String, String> response = new HashMap<>();
      List<String> generationErrors = new ArrayList<>();
      List<String> schedulingErrors = new ArrayList<>();
      TaskSchedulingContext context = new TaskSchedulingContext()
          .setTriggeredBy(CommonConstants.TaskTriggers.MANUAL_TRIGGER.name())
          .setMinionInstanceTag(minionInstanceTag)
          .setLeader(false);
      if (taskType != null) {
        context.setTasksToSchedule(Set.of(taskType));
      }
      if (tableName != null) {
        context.setTablesToSchedule(Set.of(DatabaseUtils.translateTableName(tableName, headers)));
      } else {
        context.setDatabasesToSchedule(Set.of(database));
      }
      Map<String, TaskSchedulingInfo> allTaskInfos = _pinotTaskManager.scheduleTasks(context);
      allTaskInfos.forEach((key, value) -> {
        // A generator that ran but created no task has an empty list: leave the task type out rather than return an
        // empty task name, which callers would then poll as a task and fail on
        List<String> scheduledTaskNames = value.getScheduledTaskNames();
        if (scheduledTaskNames != null && !scheduledTaskNames.isEmpty()) {
          response.put(key, String.join(",", scheduledTaskNames));
        }
        generationErrors.addAll(value.getGenerationErrors());
        schedulingErrors.addAll(value.getSchedulingErrors());
      });
      response.put(GENERATION_ERRORS_KEY, String.join(",", generationErrors));
      response.put(SCHEDULING_ERRORS_KEY, String.join(",", schedulingErrors));
      asyncResponse.resume(response);
    } catch (Exception e) {
      asyncResponse.resume(new ControllerApplicationException(LOGGER,
          String.format("Failed to schedule tasks due to error: %s", ExceptionUtils.getStackTrace(e)),
          Response.Status.INTERNAL_SERVER_ERROR, e));
    }
  }

  @POST
  @Produces(MediaType.APPLICATION_JSON)
  @Path("/tasks/execute")
  @Authorize(targetType = TargetType.CLUSTER, action = Actions.Cluster.EXECUTE_TASK)
  @Authenticate(AccessType.CREATE)
  @ApiOperation("Execute a task on minion")
  @ManagedAsync
  public void executeAdhocTask(AdhocTaskConfig adhocTaskConfig, @Suspended AsyncResponse asyncResponse,
      @Context Request requestContext) {
    try {
      try {
        asyncResponse.resume(
            _pinotTaskManager.createTask(adhocTaskConfig.getTaskType(), adhocTaskConfig.getTableName(),
                adhocTaskConfig.getTaskName(), adhocTaskConfig.getTaskConfigs()));
      } catch (TableNotFoundException e) {
        throw new ControllerApplicationException(LOGGER, "Failed to find table: " + adhocTaskConfig.getTableName(),
            Response.Status.NOT_FOUND, e);
      } catch (TaskAlreadyExistsException e) {
        throw new ControllerApplicationException(LOGGER, "Task already exists: " + adhocTaskConfig.getTaskName(),
            Response.Status.CONFLICT, e);
      } catch (UnknownTaskTypeException e) {
        throw new ControllerApplicationException(LOGGER, "Unknown task type: " + adhocTaskConfig.getTaskType(),
            Response.Status.NOT_FOUND, e);
      } catch (NoTaskScheduledException e) {
        throw new ControllerApplicationException(LOGGER,
            "No task is generated for table: " + adhocTaskConfig.getTableName() + ", with task type: "
                + adhocTaskConfig.getTaskType(), Response.Status.BAD_REQUEST, e);
      } catch (Exception e) {
        throw new ControllerApplicationException(LOGGER,
            "Failed to create adhoc task: " + ExceptionUtils.getStackTrace(e), Response.Status.INTERNAL_SERVER_ERROR,
            e);
      }
    } catch (Exception e) {
      asyncResponse.resume(e);
    }
  }

  @PUT
  @Path("/tasks/{taskType}/cleanup")
  @Authorize(targetType = TargetType.CLUSTER, action = Actions.Cluster.CLEANUP_TASK)
  @Produces(MediaType.APPLICATION_JSON)
  @Authenticate(AccessType.UPDATE)
  @ApiOperation("Clean up finished tasks (COMPLETED, FAILED) for the given task type")
  @ManagedAsync
  public void cleanUpTasks(
      @ApiParam(value = "Task type", required = true) @PathParam("taskType") String taskType,
      @Suspended AsyncResponse asyncResponse) {
    try {
      _pinotHelixTaskResourceManager.cleanUpTaskQueue(taskType);
      SuccessResponse response = new SuccessResponse("Successfully cleaned up tasks for task type: " + taskType);
      asyncResponse.resume(response);
    } catch (Exception e) {
      asyncResponse.resume(e);
    }
  }

  @PUT
  @Path("/tasks/{taskType}/stop")
  @Authorize(targetType = TargetType.CLUSTER, action = Actions.Cluster.STOP_TASK)
  @Produces(MediaType.APPLICATION_JSON)
  @Authenticate(AccessType.UPDATE)
  @ApiOperation("Stop all running/pending tasks (as well as the task queue) for the given task type")
  @ManagedAsync
  public void stopTasks(
      @ApiParam(value = "Task type", required = true) @PathParam("taskType") String taskType,
      @Suspended AsyncResponse asyncResponse) {
    try {
      _pinotHelixTaskResourceManager.stopTaskQueue(taskType);
      SuccessResponse response = new SuccessResponse("Successfully stopped tasks for task type: " + taskType);
      asyncResponse.resume(response);
    } catch (Exception e) {
      asyncResponse.resume(e);
    }
  }

  @PUT
  @Path("/tasks/{taskType}/resume")
  @Authorize(targetType = TargetType.CLUSTER, action = Actions.Cluster.RESUME_TASK)
  @Produces(MediaType.APPLICATION_JSON)
  @Authenticate(AccessType.UPDATE)
  @ApiOperation("Resume all stopped tasks (as well as the task queue) for the given task type")
  @ManagedAsync
  public void resumeTasks(
      @ApiParam(value = "Task type", required = true) @PathParam("taskType") String taskType,
      @Suspended AsyncResponse asyncResponse) {
    try {
      _pinotHelixTaskResourceManager.resumeTaskQueue(taskType);
      SuccessResponse response = new SuccessResponse("Successfully resumed tasks for task type: " + taskType);
      asyncResponse.resume(response);
    } catch (Exception e) {
      asyncResponse.resume(e);
    }
  }

  @DELETE
  @Path("/tasks/{taskType}")
  @Authorize(targetType = TargetType.CLUSTER, action = Actions.Cluster.DELETE_TASK)
  @Produces(MediaType.APPLICATION_JSON)
  @Authenticate(AccessType.DELETE)
  @ApiOperation("Delete all tasks (as well as the task queue) for the given task type")
  @ManagedAsync
  public void deleteTasks(
      @ApiParam(value = "Task type", required = true) @PathParam("taskType") String taskType,
      @ApiParam(value = "Whether to force deleting the tasks (expert only option, enable with cautious")
      @DefaultValue("false") @QueryParam("forceDelete") boolean forceDelete,
      @Suspended AsyncResponse asyncResponse) {
    try {
      _pinotHelixTaskResourceManager.deleteTaskQueue(taskType, forceDelete);
      SuccessResponse response = new SuccessResponse("Successfully deleted tasks for task type: " + taskType);
      asyncResponse.resume(response);
    } catch (Exception e) {
      asyncResponse.resume(e);
    }
  }

  @DELETE
  @Path("/tasks/task/{taskName}")
  @Authorize(targetType = TargetType.CLUSTER, action = Actions.Cluster.DELETE_TASK)
  @Produces(MediaType.APPLICATION_JSON)
  @Authenticate(AccessType.DELETE)
  @ApiOperation("Delete a single task given its task name")
  @ManagedAsync
  public void deleteTask(
      @ApiParam(value = "Task name", required = true) @PathParam("taskName") String taskName,
      @ApiParam(value = "Whether to force deleting the task (expert only option, enable with cautious")
      @DefaultValue("false") @QueryParam("forceDelete") boolean forceDelete,
      @Suspended AsyncResponse asyncResponse) {
    try {
      _pinotHelixTaskResourceManager.deleteTask(taskName, forceDelete);
      SuccessResponse response = new SuccessResponse("Successfully deleted task: " + taskName);
      asyncResponse.resume(response);
    } catch (Exception e) {
      asyncResponse.resume(e);
    }
  }

  @DELETE
  @Path("/tasks/lock/forceRelease")
  @Authorize(targetType = TargetType.TABLE, action = Actions.Table.FORCE_RELEASE_TASK_GENERATION_LOCK,
      paramName = "tableNameWithType")
  @Produces(MediaType.APPLICATION_JSON)
  @Authenticate(AccessType.DELETE)
  @ApiOperation("Force releases the task generation lock for a given table. Call this API with caution")
  public SuccessResponse forceReleaseTaskGenerationLock(
      @ApiParam(value = "Table name (with type suffix).", required = true)
      @QueryParam("tableNameWithType") String tableNameWithType) {
    try {
      _pinotTaskManager.forceReleaseLock(tableNameWithType);
      return new SuccessResponse("Successfully released task generation lock on table " + tableNameWithType
          + " for all task types");
    } catch (Exception e) {
      throw new ControllerApplicationException(LOGGER, "Failed to release task generation lock on table: "
          + tableNameWithType + ", with exception: " + ExceptionUtils.getStackTrace(e),
          Response.Status.INTERNAL_SERVER_ERROR, e);
    }
  }
}
