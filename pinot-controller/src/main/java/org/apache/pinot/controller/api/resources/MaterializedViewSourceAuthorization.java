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

import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.Response;
import org.apache.pinot.common.config.provider.TableCache;
import org.apache.pinot.common.request.DataSource;
import org.apache.pinot.common.request.Expression;
import org.apache.pinot.common.request.PinotQuery;
import org.apache.pinot.common.utils.DatabaseUtils;
import org.apache.pinot.common.utils.config.QueryOptionsUtils;
import org.apache.pinot.common.utils.request.RequestUtils;
import org.apache.pinot.controller.api.access.AccessControl;
import org.apache.pinot.controller.api.access.AccessControlFactory;
import org.apache.pinot.controller.api.access.AccessControlUtils;
import org.apache.pinot.controller.api.access.AccessType;
import org.apache.pinot.controller.api.exception.ControllerApplicationException;
import org.apache.pinot.controller.helix.core.PinotHelixResourceManager;
import org.apache.pinot.core.auth.Actions;
import org.apache.pinot.core.auth.TargetType;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.utils.CommonConstants.MaterializedViewTask;
import org.apache.pinot.spi.utils.builder.TableNameBuilder;
import org.apache.pinot.sql.ddl.compile.DdlCompiler;
import org.apache.pinot.sql.ddl.compile.MaterializedViewDdlHandler;
import org.apache.pinot.sql.parsers.CalciteSqlParser;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/// Stateless authorization checks for source tables read by materialized views.
final class MaterializedViewSourceAuthorization {
  private static final Logger LOGGER = LoggerFactory.getLogger(MaterializedViewSourceAuthorization.class);

  private MaterializedViewSourceAuthorization() {
  }

  static void check(@Nullable TableConfig tableConfig, HttpHeaders headers,
      PinotHelixResourceManager resourceManager, AccessControlFactory accessControlFactory) {
    if (tableConfig == null || tableConfig.getTaskConfig() == null) {
      return;
    }
    MaterializedViewDdlHandler handler = DdlCompiler.getMaterializedViewDdlHandler();
    Set<String> sources;
    try {
      sources = handler.getCustomRefreshSources(tableConfig);
    } catch (IllegalArgumentException e) {
      throw new ControllerApplicationException(LOGGER, "Invalid materialized view definition: " + e.getMessage(),
          Response.Status.BAD_REQUEST);
    }
    if (sources != null) {
      if (sources.isEmpty()) {
        throw new ControllerApplicationException(LOGGER, "Materialized view must identify its source tables",
            Response.Status.BAD_REQUEST);
      }
      AccessControl accessControl = accessControlFactory.create();
      for (String source : sources) {
        if (authorizeSource(source, headers, resourceManager, accessControl) == null) {
          throw new ControllerApplicationException(LOGGER, "Materialized view source OFFLINE table does not exist",
              Response.Status.BAD_REQUEST);
        }
      }
      tableConfig.setTaskConfig(handler.normalizeRefreshTask(tableConfig).getTaskConfig());
      return;
    }
    Map<String, String> taskConfig = tableConfig.getMaterializedViewTaskConfigs();
    if (taskConfig != null) {
      check(taskConfig.get(MaterializedViewTask.DEFINED_SQL_KEY), null, headers, resourceManager, accessControlFactory);
    }
  }

  static void check(@Nullable String definedSql, @Nullable String inferenceDatabase, HttpHeaders headers,
      PinotHelixResourceManager resourceManager, AccessControlFactory accessControlFactory) {
    String source = getSourceTable(definedSql);
    // Refresh runs the stored query independently of the provisioning request's database header.
    AccessControl accessControl = accessControlFactory.create();
    authorizeSource(source, headers, resourceManager, accessControl);
    // Schema inference can resolve an unqualified source against the DDL's database.
    if (inferenceDatabase != null && source.indexOf('.') < 0) {
      String inferenceSource = DatabaseUtils.constructFullyQualifiedTableName(inferenceDatabase, source);
      if (!source.equals(inferenceSource)) {
        authorizeSource(inferenceSource, headers, resourceManager, accessControl);
      }
    }
  }

  @Nullable
  private static TableConfig authorizeSource(String source, HttpHeaders headers,
      PinotHelixResourceManager resourceManager, AccessControl accessControl) {
    String sourceTable;
    try {
      sourceTable = resourceManager.getActualTableName(source, null);
    } catch (IllegalArgumentException e) {
      throw new ControllerApplicationException(LOGGER, "Invalid materialized view source table",
          Response.Status.BAD_REQUEST);
    }
    String rawTable = TableNameBuilder.extractRawTableName(sourceTable);
    String logicalTable = resourceManager.getActualLogicalTableName(rawTable, null);
    boolean logicalSource = logicalTable != null && resourceManager.getLogicalTableConfig(logicalTable) != null;
    String queryTarget = logicalSource ? logicalTable : rawTable;
    AccessControlUtils.validatePermission(queryTarget, AccessType.READ, headers, "/sql", accessControl);
    if (!accessControl.hasAccess(headers, TargetType.TABLE, queryTarget, Actions.Table.QUERY)) {
      throw new ControllerApplicationException(LOGGER, "Permission denied", Response.Status.FORBIDDEN);
    }
    if (logicalSource) {
      throw new ControllerApplicationException(LOGGER, "Materialized view sources must be physical tables",
          Response.Status.BAD_REQUEST);
    }

    TableType sourceType = TableNameBuilder.getTableTypeFromTableName(sourceTable);
    if (sourceType == TableType.REALTIME) {
      authorizeTypedSource(sourceTable, headers, accessControl);
      throw new ControllerApplicationException(LOGGER, "Materialized view source must be an OFFLINE table",
          Response.Status.BAD_REQUEST);
    }
    String offlineTable = sourceType == TableType.OFFLINE ? sourceTable
        : resourceManager.getActualTableName(TableNameBuilder.OFFLINE.tableNameWithType(rawTable), null);
    TableConfig sourceConfig = resourceManager.getTableConfig(offlineTable);
    if (sourceType == null) {
      String realtimeTable = resourceManager.getActualTableName(
          TableNameBuilder.REALTIME.tableNameWithType(rawTable), null);
      if (resourceManager.getTableConfig(realtimeTable) != null) {
        if (sourceConfig != null) {
          authorizeTypedSource(offlineTable, headers, accessControl);
        }
        authorizeTypedSource(realtimeTable, headers, accessControl);
        throw new ControllerApplicationException(LOGGER, sourceConfig != null
            ? "Materialized view source cannot be an untyped hybrid table"
            : "Materialized view source must be an OFFLINE table", Response.Status.BAD_REQUEST);
      }
    }
    authorizeTypedSource(offlineTable, headers, accessControl);
    if (sourceConfig != null) {
      Map<Expression, Expression> overrides = TableCache.createExpressionOverrideMap(offlineTable,
          sourceConfig.getQueryConfig());
      if (overrides != null && overrides.values().stream().anyMatch(RequestUtils::containsCrossTableFunction)) {
        throw new ControllerApplicationException(LOGGER, "Materialized view source must use single-table expressions",
            Response.Status.BAD_REQUEST);
      }
    }
    return sourceConfig;
  }

  private static void authorizeTypedSource(String tableName, HttpHeaders headers, AccessControl accessControl) {
    AccessControlUtils.validatePermission(tableName, AccessType.READ, headers, "/sql", accessControl);
    if (!accessControl.hasAccess(headers, TargetType.TABLE, tableName, Actions.Table.QUERY)) {
      throw new ControllerApplicationException(LOGGER, "Permission denied", Response.Status.FORBIDDEN);
    }
  }

  private static String getSourceTable(@Nullable String definedSql) {
    if (definedSql == null || definedSql.isBlank()) {
      throw new ControllerApplicationException(LOGGER, "Materialized view definition must include a source query",
          Response.Status.BAD_REQUEST);
    }
    PinotQuery query;
    try {
      query = CalciteSqlParser.compileToPinotQuery(definedSql);
    } catch (RuntimeException e) {
      throw new ControllerApplicationException(LOGGER, "Invalid materialized view source query",
          Response.Status.BAD_REQUEST);
    }
    DataSource source = query.getDataSource();
    if (source == null || !source.isSetTableName() || source.isSetJoin() || source.isSetSubquery()
        || QueryOptionsUtils.isUseMultistageEngine(query.getQueryOptions())
        || RequestUtils.containsCrossTableFunction(query.getFilterExpression())
        || RequestUtils.containsCrossTableFunction(query.getHavingExpression())
        || containsCrossTableFunction(query.getSelectList())
        || containsCrossTableFunction(query.getGroupByList())
        || containsCrossTableFunction(query.getOrderByList())) {
      throw new ControllerApplicationException(LOGGER, "Materialized view definition must read from a single table",
          Response.Status.BAD_REQUEST);
    }
    return source.getTableName();
  }

  private static boolean containsCrossTableFunction(@Nullable List<Expression> expressions) {
    return expressions != null && expressions.stream().anyMatch(RequestUtils::containsCrossTableFunction);
  }
}
