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
package org.apache.pinot.spi.query;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.JsonNode;
import com.google.common.annotations.VisibleForTesting;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.pinot.spi.accounting.ThreadAccountant;
import org.apache.pinot.spi.accounting.ThreadAccountantUtils;
import org.apache.pinot.spi.exception.EarlyTerminationException;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.apache.pinot.spi.exception.TerminationException;
import org.apache.pinot.spi.executor.DecoratorExecutorService;
import org.apache.pinot.spi.trace.LoggerConstants;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/// The [QueryThreadContext] class is a thread-local context for storing common query-related information associated to
/// the current thread.
///
/// It is used to pass information between different layers of the query execution stack without changing the method
/// signatures. This is also used to populate the [org.slf4j.MDC] context for logging.
///
/// Use [#open] to initialize the empty context. As any other [AutoCloseable] object, it should be used within a
/// try-with-resources block to ensure the context is properly closed and removed from the thread-local storage and
/// resource usage accountant.
///
/// It is made JSON serializable for debugging purpose only, and should never be serialized in production.
@JsonInclude(JsonInclude.Include.NON_NULL)
public class QueryThreadContext implements AutoCloseable {
  // Check if query should be terminated, and sample resource usage per 8192 records
  public static final int CHECK_TERMINATION_AND_SAMPLE_USAGE_RECORD_MASK = 0x1FFF;

  private static final Logger LOGGER = LoggerFactory.getLogger(QueryThreadContext.class);
  private static final ThreadLocal<QueryThreadContext> THREAD_LOCAL = new ThreadLocal<>();

  private final QueryExecutionContext _executionContext;
  @Nullable
  private final MseWorkerInfo _mseWorkerInfo;
  private final ThreadAccountant _accountant;
  // The stats of the query execution served by this thread, replaced by the query executor per execution
  private RemoteAccessStats _remoteAccessStats;
  // The resources this thread registered and has not released yet, closed by close(). Only the owning thread reads or
  // writes it, so it needs no synchronization. Created on the first registration.
  @Nullable
  private Set<AutoCloseable> _resources;

  private QueryThreadContext(QueryExecutionContext executionContext, @Nullable MseWorkerInfo mseWorkerInfo,
      ThreadAccountant accountant, RemoteAccessStats remoteAccessStats) {
    _executionContext = executionContext;
    _mseWorkerInfo = mseWorkerInfo;
    _accountant = accountant;
    _remoteAccessStats = remoteAccessStats;
    LoggerConstants.REQUEST_ID_KEY.registerInMdc(Long.toString(executionContext.getRequestId()));
    LoggerConstants.CORRELATION_ID_KEY.registerInMdc(executionContext.getCid());
    String queryHash = executionContext.getQueryHash();
    if (queryHash != null) {
      LoggerConstants.QUERY_HASH_KEY.registerInMdc(queryHash);
    }
    if (mseWorkerInfo != null) {
      LoggerConstants.STAGE_ID_KEY.registerInMdc(Integer.toString(mseWorkerInfo.getStageId()));
      LoggerConstants.WORKER_ID_KEY.registerInMdc(Integer.toString(mseWorkerInfo.getWorkerId()));
      if (!mseWorkerInfo.getUpstreamStageIds().isEmpty()) {
        LoggerConstants.UPSTREAM_STAGE_IDS_KEY.registerInMdc(
            mseWorkerInfo.getUpstreamStageIds().stream().sorted().map(String::valueOf)
                .collect(Collectors.joining(",")));
      }
      if (!mseWorkerInfo.getDownstreamStageIds().isEmpty()) {
        LoggerConstants.DOWNSTREAM_STAGE_IDS_KEY.registerInMdc(
            mseWorkerInfo.getDownstreamStageIds().stream().sorted().map(String::valueOf)
                .collect(Collectors.joining(",")));
      }
    }
  }

  public QueryExecutionContext getExecutionContext() {
    return _executionContext;
  }

  @Nullable
  public MseWorkerInfo getMseWorkerInfo() {
    return _mseWorkerInfo;
  }

  @JsonIgnore
  public ThreadAccountant getAccountant() {
    return _accountant;
  }

  /// Returns the [RemoteAccessStats] of the query execution served by the current thread.
  public RemoteAccessStats getRemoteAccessStats() {
    return _remoteAccessStats;
  }

  /// Sets the [RemoteAccessStats] of the query execution served by the current thread. Tasks submitted afterwards to a
  /// [#contextAwareExecutorService] share the same instance, so a query executor sets fresh stats when it starts an
  /// execution and every thread serving it reports into them through [#addRemoteAccesses].
  public void setRemoteAccessStats(RemoteAccessStats remoteAccessStats) {
    _remoteAccessStats = remoteAccessStats;
  }

  private void sampleUsageInternal() {
    _accountant.sampleUsage();
  }

  // Blocks the thread if the accountant has activated a pause, then re-checks termination before returning if the
  // thread actually entered the slow path. The re-check catches the case where the watcher terminated this query
  // while the thread was paused, allowing the thread to throw immediately instead of proceeding with more work. When
  // the fast-path is taken (no pause was active), the re-check is skipped since termination was just checked by the
  // caller.
  private void waitIfPausedInternal(String scope) {
    if (_accountant.waitIfPaused()) {
      checkTerminationInternal(scope);
    }
  }

  private void waitIfPausedInternal(Supplier<String> scopeSupplier) {
    if (_accountant.waitIfPaused()) {
      checkTerminationInternal(scopeSupplier);
    }
  }

  private void waitIfPausedInternal(String scope, long deadlineMs) {
    if (_accountant.waitIfPaused()) {
      checkTerminationInternal(scope, deadlineMs);
    }
  }

  private void waitIfPausedInternal(Supplier<String> scopeSupplier, long deadlineMs) {
    if (_accountant.waitIfPaused()) {
      checkTerminationInternal(scopeSupplier, deadlineMs);
    }
  }

  private void checkTerminationInternal(String scope) {
    checkTerminationInternal(scope, _executionContext.getActiveDeadlineMs());
  }

  private void checkTerminationInternal(Supplier<String> scopeSupplier) {
    checkTerminationInternal(scopeSupplier, _executionContext.getActiveDeadlineMs());
  }

  private void checkTerminationInternal(String scope, long deadlineMs) {
    TerminationException terminateException = _executionContext.getTerminateException();
    if (terminateException != null) {
      throw terminateException;
    }
    if (Thread.interrupted()) {
      throw new EarlyTerminationException("Interrupted on: " + scope);
    }
    if (System.currentTimeMillis() >= deadlineMs) {
      throw QueryErrorCode.EXECUTION_TIMEOUT.asException("Timing out on: " + scope);
    }
  }

  private void checkTerminationInternal(Supplier<String> scopeSupplier, long deadlineMs) {
    TerminationException terminateException = _executionContext.getTerminateException();
    if (terminateException != null) {
      throw terminateException;
    }
    if (Thread.interrupted()) {
      throw new EarlyTerminationException("Interrupted on: " + scopeSupplier.get());
    }
    if (System.currentTimeMillis() >= deadlineMs) {
      throw QueryErrorCode.EXECUTION_TIMEOUT.asException("Timing out on: " + scopeSupplier.get());
    }
  }

  /// Closes the [QueryThreadContext] and removes it from the thread-local storage and MDC context.
  @Override
  public void close() {
    try {
      closeResources();
    } finally {
      // Runs even when a resource throws an Error, so that a pooled thread never keeps the context of a finished task
      _accountant.clear();
      THREAD_LOCAL.remove();
      LoggerConstants.REQUEST_ID_KEY.unregisterFromMdc();
      LoggerConstants.CORRELATION_ID_KEY.unregisterFromMdc();
      LoggerConstants.QUERY_HASH_KEY.unregisterFromMdc();
      if (_mseWorkerInfo != null) {
        LoggerConstants.STAGE_ID_KEY.unregisterFromMdc();
        LoggerConstants.WORKER_ID_KEY.unregisterFromMdc();
        if (LoggerConstants.UPSTREAM_STAGE_IDS_KEY.isRegistered()) {
          LoggerConstants.UPSTREAM_STAGE_IDS_KEY.unregisterFromMdc();
        }
        if (LoggerConstants.DOWNSTREAM_STAGE_IDS_KEY.isRegistered()) {
          LoggerConstants.DOWNSTREAM_STAGE_IDS_KEY.unregisterFromMdc();
        }
      }
    }
  }

  /// Closes every resource that is still registered. A resource that fails to close does not stop the close of the
  /// others. An [Exception] is logged. The first [Error] is rethrown after every resource is closed.
  private void closeResources() {
    if (_resources == null || _resources.isEmpty()) {
      return;
    }
    // Detach the set first. A resource that unregisters itself in close() then finds no registry, and cannot modify
    // the set while it is iterated.
    Set<AutoCloseable> resources = _resources;
    _resources = null;
    LOGGER.debug("Closing {} query resources that their owners did not close", resources.size());
    Error error = null;
    for (AutoCloseable resource : resources) {
      try {
        resource.close();
      } catch (Exception e) {
        LOGGER.warn("Caught exception while closing query resource: {}", resource, e);
      } catch (Error e) {
        if (error == null) {
          error = e;
        } else {
          error.addSuppressed(e);
        }
      }
    }
    if (error != null) {
      throw error;
    }
  }

  /// Opens a new [QueryThreadContext] for the current thread and add it to the thread-local storage.
  public static QueryThreadContext open(QueryExecutionContext executionContext, ThreadAccountant accountant) {
    return open(executionContext, null, accountant);
  }

  /// Opens a new [QueryThreadContext] for the current thread and add it to the thread-local storage.
  public static QueryThreadContext open(QueryExecutionContext executionContext, @Nullable MseWorkerInfo mseWorkerInfo,
      ThreadAccountant accountant) {
    return open(executionContext, mseWorkerInfo, accountant, new RemoteAccessStats());
  }

  private static QueryThreadContext open(QueryExecutionContext executionContext, @Nullable MseWorkerInfo mseWorkerInfo,
      ThreadAccountant accountant, RemoteAccessStats remoteAccessStats) {
    QueryThreadContext threadContext =
        new QueryThreadContext(executionContext, mseWorkerInfo, accountant, remoteAccessStats);
    THREAD_LOCAL.set(threadContext);
    accountant.setupTask(threadContext);
    return threadContext;
  }

  @VisibleForTesting
  public static QueryThreadContext openForSseTest() {
    return open(QueryExecutionContext.forSseTest(), ThreadAccountantUtils.getNoOpAccountant());
  }

  @VisibleForTesting
  public static QueryThreadContext openForMseTest() {
    return open(QueryExecutionContext.forMseTest(), new MseWorkerInfo(0, 0, Set.of(), Set.of()),
        ThreadAccountantUtils.getNoOpAccountant());
  }

  /// Returns the [QueryThreadContext] for the current thread.
  public static QueryThreadContext get() {
    QueryThreadContext threadContext = THREAD_LOCAL.get();
    assert threadContext != null;
    return threadContext;
  }

  /// Returns the [QueryThreadContext] for the current thread, or `null` if not available.
  @Nullable
  public static QueryThreadContext getIfAvailable() {
    return THREAD_LOCAL.get();
  }

  /// Registers a resource that the current thread owns until it closes its [QueryThreadContext]. [#close] closes every
  /// resource that is still registered. This releases the resource when the query task ends on a timeout, a
  /// cancellation, an exception or an early termination, and not only when the owner reads to the end. The owner calls
  /// [#unregisterResource] when it closes the resource itself, which keeps the registry small.
  ///
  /// Only the current thread may use the resource, or threads that finish before the current thread closes its
  /// [QueryThreadContext]: [#close] can free off-heap memory that another thread is still reading.
  ///
  /// Rules for the resource and its owner:
  ///
  /// - The `close()` method of the resource must be idempotent. An owner that closes the resource on another thread
  ///   cannot unregister it, so the resource can be closed a second time when the task ends.
  /// - The owner unregisters the resource in the same [QueryThreadContext] that registered it.
  /// - [#close] closes the resources in an unspecified order.
  /// - The `close()` method of the resource must not register new resources. [#close] detaches the registry before
  ///   it closes the resources, so it does not close a resource registered at that time.
  ///
  /// The registry keeps a strong reference to the resource. A resource that its owner abandons stays allocated until
  /// the task ends, not until the garbage collector runs. So a task that abandons the reads of many segments holds
  /// the reader contexts of all of them until it ends.
  ///
  /// Does nothing when the resource is `null` or the thread has no [QueryThreadContext]. The resource is then released
  /// only by its owner, or by the garbage collector. This also applies after a nested [#open] on the same thread: the
  /// close of the inner context removes the thread-local context, and the resources registered after that are not
  /// tracked.
  public static void registerResource(@Nullable AutoCloseable resource) {
    if (resource == null) {
      return;
    }
    QueryThreadContext threadContext = THREAD_LOCAL.get();
    if (threadContext != null) {
      if (threadContext._resources == null) {
        threadContext._resources = Collections.newSetFromMap(new IdentityHashMap<>());
      }
      threadContext._resources.add(resource);
    }
  }

  /// Removes a resource registered with [#registerResource] by the current thread. The caller closes the resource.
  /// Does nothing when the resource is `null` or the current thread did not register it.
  public static void unregisterResource(@Nullable AutoCloseable resource) {
    if (resource == null) {
      return;
    }
    QueryThreadContext threadContext = THREAD_LOCAL.get();
    if (threadContext != null && threadContext._resources != null) {
      threadContext._resources.remove(resource);
    }
  }

  /// Registers a generic response-metadata entry (arbitrary JSON value) on the current query's
  /// [QueryExecutionContext], to be surfaced in the query response by the broker (see
  /// [QueryExecutionContext#getResponseMetadata()]). This is the entry point for code — including
  /// product extensions — that wants to attach an informational note to the response without a
  /// dedicated typed field or knowledge of the response object.
  ///
  /// Must be called from **broker-side** code: the sink lives in the broker's execution context and
  /// is not propagated from workers, so an entry registered while running on a server would be
  /// silently dropped. The `Broker` in the name records that restriction, which is a limit of the
  /// current implementation rather than of the response field it feeds: when worker-side metadata
  /// becomes supported, this method can either be renamed or joined by an `addResponseMetadata` that
  /// servers may call too, with both feeding the same generic `responseMetadata` response field.
  ///
  /// No-op when no [QueryThreadContext] is active on the current thread (e.g. tests or planning paths
  /// that run outside a query context), so callers never need a null check.
  public static void addResponseBrokerMetadata(String key, JsonNode value) {
    QueryThreadContext threadContext = getIfAvailable();
    if (threadContext != null) {
      threadContext.getExecutionContext().addResponseMetadata(key, value);
    }
  }

  /// String convenience for [#addResponseBrokerMetadata(String, JsonNode)] — the common case.
  public static void addResponseBrokerMetadata(String key, String value) {
    QueryThreadContext threadContext = getIfAvailable();
    if (threadContext != null) {
      threadContext.getExecutionContext().addResponseMetadata(key, value);
    }
  }

  /// Records remote accesses (local cache misses) and the bytes they read on the [RemoteAccessStats] of the query
  /// execution served by the current thread. No-op when the current thread has no [QueryThreadContext], e.g. when the
  /// remote data is read to load a segment.
  public static void addRemoteAccesses(long numRemoteAccesses, long remoteAccessBytes) {
    QueryThreadContext threadContext = THREAD_LOCAL.get();
    if (threadContext != null) {
      threadContext._remoteAccessStats.addRemoteAccesses(numRemoteAccesses, remoteAccessBytes);
    }
  }

  /// Records direct remote accesses, i.e. reads that went to the remote storage tier directly instead of through the
  /// buffers fetched for the query, and the bytes they read on the [RemoteAccessStats] of the query execution served
  /// by the current thread. No-op when the current thread has no [QueryThreadContext].
  public static void addDirectRemoteAccesses(long numDirectRemoteAccesses, long directRemoteAccessBytes) {
    QueryThreadContext threadContext = THREAD_LOCAL.get();
    if (threadContext != null) {
      threadContext._remoteAccessStats.addDirectRemoteAccesses(numDirectRemoteAccesses, directRemoteAccessBytes);
    }
  }

  /// Merges the given stats, e.g. the ones of a released fetch, into the [RemoteAccessStats] of the query execution
  /// served by the current thread. No-op when the current thread has no [QueryThreadContext].
  public static void mergeRemoteAccessStats(RemoteAccessStats remoteAccessStats) {
    QueryThreadContext threadContext = THREAD_LOCAL.get();
    if (threadContext != null) {
      threadContext._remoteAccessStats.merge(remoteAccessStats);
    }
  }

  /// Returns a new [ExecutorService] whose tasks will be executed with the [QueryThreadContext] initialized with the
  /// state of the thread submitting the tasks. The [Future] of each task passed to `submit()` is registered for
  /// cancellation when the query is terminated, until the task is done. Tasks passed to `execute()` are not registered.
  public static ExecutorService contextAwareExecutorService(ExecutorService executorService) {
    return contextAwareExecutorService(executorService, true);
  }

  /// Returns a new [ExecutorService] whose tasks will be executed with the [QueryThreadContext] initialized with the
  /// state of the thread submitting the tasks.
  ///
  /// When tasks are registered for cancellation, `submit()` wraps each task in its own [FutureTask] and passes it to
  /// `execute()` of the given executor, not to its `submit()`. This makes no difference for executors that implement
  /// `submit()` as a [FutureTask] plus `execute()`, like `AbstractExecutorService`.
  /// @param registerTaskForCancellation If true, tasks passed to `submit()` are registered with
  ///                                    QueryExecutionContext.addTask() and will be cancelled (via Thread.interrupt())
  ///                                    when the query is terminated. Set to false for executors where interrupt could
  ///                                    cause corruption
  public static ExecutorService contextAwareExecutorService(ExecutorService executorService,
      boolean registerTaskForCancellation) {
    return new DecoratorExecutorService(executorService) {
      @Override
      public <T> Future<T> submit(Callable<T> task) {
        if (!registerTaskForCancellation) {
          return super.submit(task);
        }
        QueryExecutionContext executionContext = get().getExecutionContext();
        return executeRegistered(new RegisteredTask<>(decorate(task), executionContext), executionContext);
      }

      @Override
      public <T> Future<T> submit(Runnable task, T result) {
        if (!registerTaskForCancellation) {
          return super.submit(task, result);
        }
        QueryExecutionContext executionContext = get().getExecutionContext();
        return executeRegistered(new RegisteredTask<>(decorate(task), result, executionContext), executionContext);
      }

      @Override
      public Future<?> submit(Runnable task) {
        return submit(task, null);
      }

      /// Registers the task before it is handed to the executor, so that it cannot finish before it is registered.
      /// If the query is already terminated, [QueryExecutionContext#addTask] cancels the task and it does not run.
      private <T> Future<T> executeRegistered(RegisteredTask<T> task, QueryExecutionContext executionContext) {
        executionContext.addTask(task);
        if (task.isCancelled()) {
          return task;
        }
        try {
          _executorService.execute(task);
        } catch (RuntimeException e) {
          executionContext.removeTask(task);
          throw e;
        }
        return task;
      }

      @Override
      protected <T> Callable<T> decorate(Callable<T> task) {
        // NOTE: When registerTaskForCancellation is false, the task may not come from query execution, in which case
        //       the thread context might not be set up.
        QueryThreadContext parentThreadContext = registerTaskForCancellation ? get() : getIfAvailable();
        if (parentThreadContext != null) {
          // Captured at submission, so that the task reports into the execution that submitted it
          RemoteAccessStats remoteAccessStats = parentThreadContext._remoteAccessStats;
          return () -> {
            try (QueryThreadContext ignore = open(parentThreadContext._executionContext,
                parentThreadContext._mseWorkerInfo, parentThreadContext._accountant, remoteAccessStats)) {
              return task.call();
            }
          };
        } else {
          return task;
        }
      }

      @Override
      protected Runnable decorate(Runnable task) {
        // NOTE: When registerTaskForCancellation is false, the task may not come from query execution, in which case
        //       the thread context might not be set up.
        QueryThreadContext parentThreadContext = registerTaskForCancellation ? get() : getIfAvailable();
        if (parentThreadContext != null) {
          // Captured at submission, so that the task reports into the execution that submitted it
          RemoteAccessStats remoteAccessStats = parentThreadContext._remoteAccessStats;
          return () -> {
            try (QueryThreadContext ignore = open(parentThreadContext._executionContext,
                parentThreadContext._mseWorkerInfo, parentThreadContext._accountant, remoteAccessStats)) {
              task.run();
            }
          };
        } else {
          return task;
        }
      }
    };
  }

  /// A task registered with the [QueryExecutionContext] for cancellation. It removes itself from the context once it is
  /// done, so that the context does not keep its result reachable.
  private static final class RegisteredTask<T> extends FutureTask<T> {
    private final QueryExecutionContext _executionContext;

    RegisteredTask(Callable<T> callable, QueryExecutionContext executionContext) {
      super(callable);
      _executionContext = executionContext;
    }

    RegisteredTask(Runnable runnable, @Nullable T result, QueryExecutionContext executionContext) {
      super(runnable, result);
      _executionContext = executionContext;
    }

    @Override
    protected void done() {
      _executionContext.removeTask(this);
    }
  }

  /// Checks if the query should be terminated.
  /// @param scopeSupplier Supplier for the scope description to include in the exception message if the query is
  ///                      terminated.
  public static void checkTermination(Supplier<String> scopeSupplier) {
    QueryThreadContext threadContext = THREAD_LOCAL.get();
    // NOTE: In production code, threadContext should never be null. It might be null in tests when QueryThreadContext
    //       is not set up.
    if (threadContext != null) {
      threadContext.checkTerminationInternal(scopeSupplier);
      threadContext.waitIfPausedInternal(scopeSupplier);
    }
  }

  /// Checks if the query should be terminated.
  /// @param scopeSupplier Supplier for the scope description to include in the exception message if the query is
  ///                      terminated.
  /// @param deadlineMs    Deadline in milliseconds to check for query timeout.
  public static void checkTermination(Supplier<String> scopeSupplier, long deadlineMs) {
    QueryThreadContext threadContext = THREAD_LOCAL.get();
    // NOTE: In production code, threadContext should never be null. It might be null in tests when QueryThreadContext
    //       is not set up.
    if (threadContext != null) {
      threadContext.checkTerminationInternal(scopeSupplier, deadlineMs);
      threadContext.waitIfPausedInternal(scopeSupplier, deadlineMs);
    }
  }

  /// Samples the resource usage for the current thread and account it to the query.
  public static void sampleUsage() {
    QueryThreadContext threadContext = THREAD_LOCAL.get();
    // NOTE: In production code, threadContext should never be null. It might be null in tests when QueryThreadContext
    //       is not set up.
    if (threadContext != null) {
      threadContext.sampleUsageInternal();
    }
  }

  /// Checks if the query should be terminated, and samples the resource usage for the current thread and account it
  /// to the query.
  public static void checkTerminationAndSampleUsage(String scope) {
    QueryThreadContext threadContext = THREAD_LOCAL.get();
    // NOTE: In production code, threadContext should never be null. It might be null in tests when QueryThreadContext
    //       is not set up.
    if (threadContext != null) {
      threadContext.checkTerminationInternal(scope);
      threadContext.sampleUsageInternal();
      threadContext.waitIfPausedInternal(scope);
    }
  }

  /// Checks if the query should be terminated, and samples the resource usage for the current thread and account it
  /// to the query.
  public static void checkTerminationAndSampleUsage(Supplier<String> scopeSupplier) {
    QueryThreadContext threadContext = THREAD_LOCAL.get();
    // NOTE: In production code, threadContext should never be null. It might be null in tests when QueryThreadContext
    //       is not set up.
    if (threadContext != null) {
      threadContext.checkTerminationInternal(scopeSupplier);
      threadContext.sampleUsageInternal();
      threadContext.waitIfPausedInternal(scopeSupplier);
    }
  }

  /// Checks if the query should be terminated, and samples the resource usage for the current thread and account it
  /// to the query.
  public static void checkTerminationAndSampleUsage(String scope, long deadlineMs) {
    QueryThreadContext threadContext = THREAD_LOCAL.get();
    // NOTE: In production code, threadContext should never be null. It might be null in tests when QueryThreadContext
    //       is not set up.
    if (threadContext != null) {
      threadContext.checkTerminationInternal(scope, deadlineMs);
      threadContext.sampleUsageInternal();
      threadContext.waitIfPausedInternal(scope, deadlineMs);
    }
  }

  /// Checks if the query should be terminated, and samples the resource usage for the current thread and account it
  /// to the query.
  public static void checkTerminationAndSampleUsage(Supplier<String> scopeSupplier, long deadlineMs) {
    QueryThreadContext threadContext = THREAD_LOCAL.get();
    // NOTE: In production code, threadContext should never be null. It might be null in tests when QueryThreadContext
    //       is not set up.
    if (threadContext != null) {
      threadContext.checkTerminationInternal(scopeSupplier, deadlineMs);
      threadContext.sampleUsageInternal();
      threadContext.waitIfPausedInternal(scopeSupplier, deadlineMs);
    }
  }

  /// Checks if the query should be terminated, and samples the resource usage for the current thread and account it
  /// to the query periodically based on the number of records processed.
  public static void checkTerminationAndSampleUsagePeriodically(int numRecordsProcessed, String scope) {
    if ((numRecordsProcessed & CHECK_TERMINATION_AND_SAMPLE_USAGE_RECORD_MASK) == 0) {
      checkTerminationAndSampleUsage(scope);
    }
  }

  /// Checks if the query should be terminated, and samples the resource usage for the current thread and account it
  /// to the query periodically based on the number of records processed.
  public static void checkTerminationAndSampleUsagePeriodically(int numRecordsProcessed, String scope,
      long deadlineMs) {
    if ((numRecordsProcessed & CHECK_TERMINATION_AND_SAMPLE_USAGE_RECORD_MASK) == 0) {
      checkTerminationAndSampleUsage(scope, deadlineMs);
    }
  }

  /// Returns the [TerminationException] if the query associated to the current thread has been terminated, or `null`
  /// otherwise.
  @Nullable
  public static TerminationException getTerminateException() {
    QueryThreadContext threadContext = THREAD_LOCAL.get();
    // NOTE: In production code, threadContext should never be null. It might be null in tests when QueryThreadContext
    //       is not set up.
    return threadContext != null ? threadContext.getExecutionContext().getTerminateException() : null;
  }

  public static class MseWorkerInfo {
    private final int _stageId;
    private final int _workerId;
    private final Set<Integer> _upstreamStageIds;
    private final Set<Integer> _downstreamStageIds;

    public MseWorkerInfo(int stageId, int workerId) {
      this(stageId, workerId, Set.of(), Set.of());
    }

    public MseWorkerInfo(int stageId, int workerId, Set<Integer> upstreamStageIds, Set<Integer> downstreamStageIds) {
      _stageId = stageId;
      _workerId = workerId;
      _upstreamStageIds = upstreamStageIds;
      _downstreamStageIds = downstreamStageIds;
    }

    public int getStageId() {
      return _stageId;
    }

    public int getWorkerId() {
      return _workerId;
    }

    public Set<Integer> getUpstreamStageIds() {
      return _upstreamStageIds;
    }

    public Set<Integer> getDownstreamStageIds() {
      return _downstreamStageIds;
    }
  }
}
