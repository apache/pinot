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
package org.apache.pinot.server.warmup;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.util.concurrent.FutureCallback;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.MoreExecutors;
import com.google.common.util.concurrent.RateLimiter;
import io.grpc.Deadline;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import javax.annotation.Nullable;
import org.apache.helix.HelixManager;
import org.apache.pinot.common.auth.AuthProviderUtils;
import org.apache.pinot.common.metrics.ServerMeter;
import org.apache.pinot.common.metrics.ServerMetrics;
import org.apache.pinot.common.request.InstanceRequest;
import org.apache.pinot.common.utils.config.QueryOptionsUtils;
import org.apache.pinot.common.utils.helix.HelixHelper;
import org.apache.pinot.core.data.manager.InstanceDataManager;
import org.apache.pinot.core.query.request.ServerQueryRequest;
import org.apache.pinot.core.query.scheduler.QueryScheduler;
import org.apache.pinot.segment.local.data.manager.SegmentDataManager;
import org.apache.pinot.segment.local.data.manager.TableDataManager;
import org.apache.pinot.segment.spi.memory.DataBuffer;
import org.apache.pinot.spi.auth.AuthProvider;
import org.apache.pinot.spi.config.table.PageCacheWarmupConfig;
import org.apache.pinot.spi.config.table.QuotaConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.CommonConstants.Broker.Request.QueryOptionKey;
import org.apache.pinot.sql.parsers.CalciteSqlCompiler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/// Executes “warm‑up” queries against Pinot segments to proactively populate the OS page cache
/// after a host restart or during a segment refresh.
/// <p>
/// <b>Why do we need this?</b><br>
/// When a server restarts—or when large numbers of segments are replaced because of data refresh—
/// none of the segment files are resident in the OS page cache.  The first few
/// user queries therefore incur expensive disk reads, triggering latency spikes
/// and potential SLO breaches.  By replaying a curated set of “warm‑up” queries at controlled
/// QPS, we fault in the hottest pages before real traffic arrives, smoothing the
/// cold‑start curve.
///
/// <ul>
///   <li>{@link #startWarmupOnRestart()} – Invoked at server startup.  Iterates over every table
///       hosted by the instance and kicks off warm‑up if the table’s {@code onRestart}
///       {@link PageCacheWarmupConfig.Spec} is enabled.</li>
///   <li>{@link #startWarmupOnRefresh(String, List, List)} – Invoked by the controller
///       after a segment refresh.  Optionally receives pre‑computed warm‑up queries and/or a list
///       of freshly‑downloaded segments to target.</li>
/// </ul>
///
/// <ul>
///   <li><b>Per‑table QPS budgeting</b>:  QPS defaults to the table’s configured max QPS
///   ({@link QuotaConfig#getMaxQPS()}) divided by replication factor, if not provided in the
///   {@link PageCacheWarmupConfig} and replication factor.
///   </li>
///   <li><b>Segment selection</b>:  By default all resident segments are warmed up, but the refresh
///       path allows a <i>segment filter</i> so we don’t thrash the cache with untargeted reads.</li>
///   <li><b>Time‑bounded execution</b>:  Both the instance‑level warm‑up window and table‑level
///       warm‑up duration are enforced; overruns are logged and counted via
///       {@link ServerMeter#PAGE_CACHE_WARMUP_SERVER_ERRORS}.</li>
/// </ul>
///
///
public class PageCacheWarmupServerQueryExecutor {
  private static final Logger LOGGER = LoggerFactory.getLogger(PageCacheWarmupServerQueryExecutor.class);
  private final InstanceDataManager _instanceDataManager;
  private final QueryScheduler _queryScheduler;
  private final long _maxPageCacheWarmupDurationMs;
  private final long _defaultQueryTimeoutMs;
  private final double _refreshWarmupQpsRateLimit;
  private final ServerMetrics _serverMetrics;
  private final HelixManager _helixManager;
  private final AuthProvider _authProvider;

  public PageCacheWarmupServerQueryExecutor(InstanceDataManager instanceDataManager, QueryScheduler queryScheduler,
                                            PinotConfiguration config, HelixManager helixManager) {
    _instanceDataManager = instanceDataManager;
    _queryScheduler = queryScheduler;
    _maxPageCacheWarmupDurationMs = config.getProperty(CommonConstants.Server.MAX_PAGECACHE_WARMUP_DURATION_MS,
        CommonConstants.Server.DEFAULT_MAX_PAGECACHE_WARMUP_DURATION_MS);
    _defaultQueryTimeoutMs = config.getProperty(CommonConstants.Server.CONFIG_OF_QUERY_EXECUTOR_TIMEOUT,
        CommonConstants.Server.DEFAULT_QUERY_EXECUTOR_TIMEOUT_MS);
    _refreshWarmupQpsRateLimit = config.getProperty(CommonConstants.Server.MAX_PAGECACHE_REFRESH_WARMUP_QPS_RATE,
        CommonConstants.Server.DEFAULT_MAX_PAGECACHE_REFRESH_WARMUP_QPS_RATE);
    _serverMetrics = ServerMetrics.get();
    _helixManager = helixManager;
    _authProvider = createControllerAuthProvider(config);
  }

  @VisibleForTesting
  static AuthProvider createControllerAuthProvider(PinotConfiguration config) {
    PinotConfiguration instanceConfig = config.subset(CommonConstants.Server.INSTANCE_DATA_MANAGER_CONFIG_PREFIX);
    return AuthProviderUtils.extractAuthProvider(instanceConfig, CommonConstants.Server.CONFIG_OF_AUTH);
  }

  public void startWarmupOnRestart() {
    Set<String> tables = _instanceDataManager.getAllTables();
    Deadline instanceDeadline = Deadline.after(_maxPageCacheWarmupDurationMs, TimeUnit.MILLISECONDS);
    for (String tableNameWithType : tables) {
      try {
        if (Thread.currentThread().isInterrupted()) {
          return;
        }
        if (instanceDeadline.isExpired()) {
          _serverMetrics.addMeteredGlobalValue(ServerMeter.PAGE_CACHE_WARMUP_SERVER_ERRORS, 1L);
          LOGGER.warn("Instance Warmup timeout exceeded");
          break;
        }
        TableConfig tableConfig = getTableConfig(tableNameWithType);
        if (tableConfig == null) {
          continue;
        }
        PageCacheWarmupConfig warmupConfig = tableConfig.getPageCacheWarmupConfig();
        PageCacheWarmupConfig.Spec spec = warmupConfig != null ? warmupConfig.getOnRestart() : null;
        if (spec == null || !spec.isEnabled()) {
          continue;
        }
        double warmupQps = spec.getQpsLimit() != null
            ? spec.getQpsLimit()
            : Math.max(getQpsPerReplica(tableConfig), 1);
        Deadline tableDeadline = Deadline.after(spec.getMaxWarmupDurationSeconds(), TimeUnit.SECONDS);
        warmupTable(tableNameWithType, instanceDeadline.minimum(tableDeadline), null, null, warmupQps);
      } catch (Exception e) {
        String errorMessage = String.format("PageCache warmup failed on restart for table: %s", tableNameWithType);
        handleError(tableNameWithType, errorMessage, e);
      }
    }
  }

  // For restart the warmup queries and refresh segments would be provided
  public void startWarmupOnRefresh(String tableNameWithType, List<String> warmupQueries, List<String> segmentFilter) {
    try {
      TableConfig tableConfig = getTableConfig(tableNameWithType);
      if (tableConfig == null) {
        return;
      }
      PageCacheWarmupConfig warmupConfig = tableConfig.getPageCacheWarmupConfig();
      PageCacheWarmupConfig.Spec spec = warmupConfig != null ? warmupConfig.getOnRefresh() : null;
      if (spec == null || !spec.isEnabled()) {
        return;
      }
      double warmupQps = spec.getQpsLimit() != null
          ? spec.getQpsLimit()
          // Apply rate limit if not specified to avoid overwhelming the server since it is handling live traffic
          : Math.max(getQpsPerReplica(tableConfig) * _refreshWarmupQpsRateLimit, 1);
      warmupTable(tableNameWithType, spec, warmupQueries, segmentFilter, warmupQps);
    } catch (Exception e) {
      String errorMessage = String.format("PageCache warmup failed on refresh for table: %s", tableNameWithType);
      handleError(tableNameWithType, errorMessage, e);
    }
  }

  private TableConfig getTableConfig(String tableNameWithType) {
    TableDataManager tableDataManager = _instanceDataManager.getTableDataManager(tableNameWithType);
    if (tableDataManager == null) {
      return null;
    }
    return tableDataManager.getCachedTableConfigAndSchema().getLeft();
  }

  private double getQpsPerReplica(TableConfig tableConfig) {
    QuotaConfig quotaConfig = tableConfig.getQuotaConfig();
    if (quotaConfig == null || quotaConfig.getMaxQPS() <= 0) {
      // No QPS quota configured; callers floor the warmup QPS to 1.
      return 0;
    }
    return quotaConfig.getMaxQPS() / tableConfig.getReplication();
  }

  private void handleError(String tableNameWithType, String errorMessage, Exception e) {
    _serverMetrics.addMeteredGlobalValue(ServerMeter.PAGE_CACHE_WARMUP_SERVER_ERRORS, 1L);
    LOGGER.error(errorMessage, e);
    throw new RuntimeException(errorMessage, e);
  }

  @VisibleForTesting
  public void warmupTable(String tableNameWithType, PageCacheWarmupConfig.Spec warmupSpec,
                           @Nullable List<String> warmupQueries, @Nullable List<String> segmentFilter,
                           double warmupQps) throws Exception {
    warmupTable(tableNameWithType, Deadline.after(warmupSpec.getMaxWarmupDurationSeconds(), TimeUnit.SECONDS),
        warmupQueries, segmentFilter, warmupQps);
  }

  @VisibleForTesting
  void warmupTable(String tableNameWithType, Deadline deadline, @Nullable List<String> warmupQueries,
      @Nullable List<String> segmentFilter, double warmupQps)
      throws Exception {
    TableDataManager tableDataManager = _instanceDataManager.getTableDataManager(tableNameWithType);
    if (tableDataManager == null) {
      LOGGER.warn("No table data manager for table: {}, skipping warmup", tableNameWithType);
      return;
    }
    List<String> segments = getSegments(tableDataManager, segmentFilter);
    if (segments.isEmpty()) {
      LOGGER.info("Skipping warmup, no segments found for table: {}", tableNameWithType);
      return;
    }
    List<String> queries = warmupQueries;
    if (queries == null) {
      if (deadline.isExpired()) {
        return;
      }
      // Controller discovery and provider lookups can block before the HTTP timeout starts. Bound the whole
      // fetch, including retries, without waiting for a blocked provider to finish during cancellation.
      FutureTask<List<String>> fetch = new FutureTask<>(() -> {
        String controllerUrl = HelixHelper.getControllerUrl(_helixManager);
        if (controllerUrl == null || deadline.isExpired()) {
          return null;
        }
        return PageCacheWarmupQueryUtils.getWarmupQueries(tableNameWithType, new URI(controllerUrl), _authProvider,
            deadline);
      });
      Thread.startVirtualThread(fetch);
      try {
        queries = fetch.get(deadline.timeRemaining(TimeUnit.NANOSECONDS), TimeUnit.NANOSECONDS);
      } catch (TimeoutException e) {
        LOGGER.warn("Timed out fetching warmup queries for table: {}", tableNameWithType);
        _serverMetrics.addMeteredGlobalValue(ServerMeter.PAGE_CACHE_WARMUP_SERVER_ERRORS, 1L);
        return;
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return;
      } finally {
        fetch.cancel(true);
      }
      if (queries == null || queries.isEmpty()) {
        LOGGER.warn("No warmup queries found for table: {}", tableNameWithType);
        return;
      }
    }
    executeWarmupQueries(tableNameWithType, queries, segments, deadline, warmupQps);
  }

  private List<String> getSegments(TableDataManager tableDataManager, List<String> segmentFilter) {
    List<SegmentDataManager> segmentManagers = tableDataManager.acquireAllSegments();
    List<String> selectedSegments = new ArrayList<>();
    try {
      for (SegmentDataManager manager : segmentManagers) {
        if (segmentFilter == null || segmentFilter.contains(manager.getSegment().getSegmentMetadata().getName())) {
          selectedSegments.add(manager.getSegment().getSegmentName());
        }
      }
    } finally {
      for (SegmentDataManager manager : segmentManagers) {
        tableDataManager.releaseSegment(manager);
      }
    }
    return selectedSegments;
  }

  private void executeWarmupQueries(String tableNameWithType, List<String> queries, List<String> segments,
      Deadline deadline, double warmupQps) {
    LOGGER.info("Starting warmup for table={}, totalQueries={}, remainingMs={}, warmupQps={}",
        tableNameWithType, queries.size(), deadline.timeRemaining(TimeUnit.MILLISECONDS), warmupQps);

    // Rate limiter for warmup queries
    RateLimiter rateLimiter = warmupQps > 0 ? RateLimiter.create(warmupQps) : null;

    // Track the timeout-bounded query chains so the per-query timeout is what allOf() waits on.
    List<CompletableFuture<?>> futures = new ArrayList<>();

    for (String query : queries) {
      if (rateLimiter != null && !rateLimiter.tryAcquire(deadline.timeRemaining(TimeUnit.NANOSECONDS),
          TimeUnit.NANOSECONDS)) {
        break;
      }
      if (deadline.isExpired()) {
        LOGGER.info("Skipping remaining queries as warmup duration has elapsed for table={}", tableNameWithType);
        break;
      }

      // Query execution logic
      try {
        InstanceRequest instanceRequest = new InstanceRequest(0L, CalciteSqlCompiler.compileToBrokerRequest(query));
        instanceRequest.setSearchSegments(segments);

        ServerQueryRequest serverQueryRequest = new ServerQueryRequest(instanceRequest, _serverMetrics,
            System.currentTimeMillis());
        // Both the scheduler and executor read the timeout from the submitted request's query options.
        Map<String, String> queryOptions = serverQueryRequest.getQueryContext().getQueryOptions();
        Long queryTimeoutMs = QueryOptionsUtils.getTimeoutMs(queryOptions);
        long timeoutMs = Math.min(deadline.timeRemaining(TimeUnit.MILLISECONDS),
            queryTimeoutMs != null ? queryTimeoutMs : _defaultQueryTimeoutMs);
        if (timeoutMs <= 0) {
          break;
        }
        queryOptions.put(QueryOptionKey.TIMEOUT_MS, Long.toString(timeoutMs));
        _serverMetrics.addMeteredGlobalValue(ServerMeter.PAGE_CACHE_WARMUP_QUERIES, 1L);

        // Execute query with timeout
        ListenableFuture<DataBuffer> listenableFuture = _queryScheduler.submitResponse(serverQueryRequest);
        CompletableFuture<DataBuffer> queryFuture = toCompletableFuture(listenableFuture);
        CompletableFuture<Void> trackedFuture = queryFuture.orTimeout(timeoutMs, TimeUnit.MILLISECONDS)
            .thenAccept(result -> LOGGER.info("Successfully executed warmup query={}", query))
            .exceptionally(ex -> {
              if (ex instanceof TimeoutException) {
                LOGGER.warn("Query execution timed out for table={} query={}", tableNameWithType, query, ex);
              } else {
                LOGGER.error("Failed to execute warmup for table={} query={}", tableNameWithType, query, ex);
              }
              _serverMetrics.addMeteredGlobalValue(ServerMeter.PAGE_CACHE_WARMUP_SERVER_ERRORS, 1L);
              return null;
            });
        futures.add(trackedFuture);
      } catch (Exception e) {
        LOGGER.error("Error while warmup query for table={}, query={}", tableNameWithType, query, e);
        _serverMetrics.addMeteredGlobalValue(ServerMeter.PAGE_CACHE_WARMUP_SERVER_ERRORS, 1L);
      }
    }
    try {
      // Wait for all futures to complete within the remaining table-level warmup budget
      CompletableFuture<Void> allFutures = CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]));
      allFutures.get(deadline.timeRemaining(TimeUnit.NANOSECONDS), TimeUnit.NANOSECONDS);
      LOGGER.info("Warmup completed for table={}", tableNameWithType);
    } catch (TimeoutException e) {
      LOGGER.error("Table warmup timeout exceeded for table={}", tableNameWithType);
      _serverMetrics.addMeteredGlobalValue(ServerMeter.PAGE_CACHE_WARMUP_SERVER_ERRORS, 1L);
      // Stop awaiting the query chains that ran past the table budget (best-effort: this does not
      // interrupt the underlying scheduler task, it just releases the warmup's references to them).
      for (CompletableFuture<?> future : futures) {
        if (!future.isDone()) {
          future.cancel(true);
        }
      }
    } catch (Exception e) {
      LOGGER.error("Error during warmup execution for table={}", tableNameWithType, e);
    }
  }

  // Helper method to convert ListenableFuture to CompletableFuture
  private <T> CompletableFuture<T> toCompletableFuture(ListenableFuture<T> listenableFuture) {
    CompletableFuture<T> completableFuture = new CompletableFuture<>();

    Futures.addCallback(listenableFuture, new FutureCallback<T>() {
      @Override
      public void onSuccess(T result) {
        completableFuture.complete(result);
      }
      @Override
      public void onFailure(Throwable t) {
        completableFuture.completeExceptionally(t);
      }
    }, MoreExecutors.directExecutor());
    return completableFuture;
  }
}
