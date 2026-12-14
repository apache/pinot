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
package org.apache.pinot.core.util;

import com.google.common.util.concurrent.Uninterruptibles;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.pinot.core.query.scheduler.SchedulerGroupAccountant;
import org.apache.pinot.core.query.scheduler.resources.BoundedAccountingExecutor;
import org.apache.pinot.spi.accounting.ThreadAccountantUtils;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.apache.pinot.spi.exception.QueryException;
import org.apache.pinot.spi.query.QueryExecutionContext;
import org.apache.pinot.spi.query.QueryThreadContext;
import org.apache.pinot.util.TestUtils;
import org.testng.Assert;
import org.testng.annotations.Test;

import static org.mockito.Mockito.mock;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import static org.testng.Assert.fail;


public class QueryMultiThreadingUtilsTest {
  @Test
  public void testGetNumTasksForQuery() {
    Assert.assertEquals(QueryMultiThreadingUtils.getNumTasksForQuery(1, 2), 1);
    Assert.assertEquals(QueryMultiThreadingUtils.getNumTasksForQuery(3, 2), 2);
    Assert.assertEquals(QueryMultiThreadingUtils.getNumTasksForQuery(0, -1), 1);
    int numOps = QueryMultiThreadingUtils.MAX_NUM_THREADS_PER_QUERY;
    // TaskUtils.MAX_NUM_THREADS_PER_QUERY at max
    Assert.assertEquals(QueryMultiThreadingUtils.getNumTasksForQuery(numOps + 10, -1),
        QueryMultiThreadingUtils.MAX_NUM_THREADS_PER_QUERY);
    // But 1 at min
    Assert.assertEquals(QueryMultiThreadingUtils.getNumTasksForQuery(numOps - 1, -1), Math.max(1, numOps - 1));
  }

  @Test
  public void testGetNumTasks() {
    Assert.assertEquals(QueryMultiThreadingUtils.getNumTasks(2, 3, 4), 1);
    Assert.assertEquals(QueryMultiThreadingUtils.getNumTasks(7, 3, 4), 3);
    Assert.assertEquals(QueryMultiThreadingUtils.getNumTasks(9, 3, 4), 3);
    Assert.assertEquals(QueryMultiThreadingUtils.getNumTasks(10, 3, 4), 4);
    Assert.assertEquals(QueryMultiThreadingUtils.getNumTasks(100, 3, 4), 4);
    int targetPerThread = 5;
    int numWorkUnits = QueryMultiThreadingUtils.MAX_NUM_THREADS_PER_QUERY * targetPerThread;
    Assert.assertEquals(QueryMultiThreadingUtils.getNumTasks(numWorkUnits + 10, targetPerThread, -1),
        QueryMultiThreadingUtils.MAX_NUM_THREADS_PER_QUERY);
  }

  @Test
  public void testRunTasksWithDeadline() {
    ExecutorService exec = Executors.newCachedThreadPool();
    AtomicInteger sum = new AtomicInteger(0);
    QueryMultiThreadingUtils.runTasksWithDeadline(5, index -> index, sum::addAndGet, e -> {
    }, exec, System.currentTimeMillis() + 500);
    // sum of 0, 1, .., 4 indices.
    Assert.assertEquals(sum.get(), 10);

    // Task throws exception before timeout.
    Exception[] err = new Exception[1];
    QueryMultiThreadingUtils.runTasksWithDeadline(5, index -> {
      throw new RuntimeException("oops: " + index);
    }, sum::addAndGet, e -> err[0] = e, exec, System.currentTimeMillis() + 500);
    Assert.assertTrue(err[0].getMessage().contains("oops"));

    // Task timed out.
    QueryMultiThreadingUtils.runTasksWithDeadline(5, index -> {
      try {
        Thread.sleep(10_000);
        return index;
      } catch (InterruptedException e) {
        throw new RuntimeException(e);
      }
    }, sum::addAndGet, e -> err[0] = e, exec, System.currentTimeMillis() + 500);
    Assert.assertTrue(err[0] instanceof TimeoutException);
  }

  @Test(timeOut = 15_000)
  public void testSubmissionTimeoutWaitsForRunningTask()
      throws Exception {
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch interrupted = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    try (ExecutorService pool = Executors.newFixedThreadPool(2)) {
      BoundedAccountingExecutor bounded = new BoundedAccountingExecutor(pool, 1, mock(SchedulerGroupAccountant.class));
      Future<QueryException> caller = pool.submit(() -> {
        long start = System.currentTimeMillis();
        long deadline = start + 600;
        QueryExecutionContext execution = new QueryExecutionContext(QueryExecutionContext.QueryType.SSE, 42L, "id",
            "test", start, deadline, deadline, "broker", "server", "hash");
        try (QueryThreadContext ignored =
            QueryThreadContext.open(execution, ThreadAccountantUtils.getNoOpAccountant())) {
          return expectThrows(QueryException.class, () -> QueryMultiThreadingUtils.runTasksWithDeadline(2, index -> {
            started.countDown();
            try {
              release.await();
            } catch (InterruptedException e) {
              // A cancelled future can still be reading a segment while it unwinds.
              interrupted.countDown();
              Uninterruptibles.awaitUninterruptibly(release);
            }
            return index;
          }, result -> fail("Unexpected result"), e -> fail("Unexpected collection error", e),
              QueryThreadContext.contextAwareExecutorService(bounded), deadline));
        }
      });
      try {
        assertTrue(started.await(5, TimeUnit.SECONDS));
        assertTrue(interrupted.await(5, TimeUnit.SECONDS), "Submission timeout did not cancel the running task");
        expectThrows(TimeoutException.class, () -> caller.get(100, TimeUnit.MILLISECONDS));
      } finally {
        release.countDown();
      }
      assertEquals(caller.get(3, TimeUnit.SECONDS).getErrorCode(), QueryErrorCode.EXECUTION_TIMEOUT);
    }
  }

  /// The results of the tasks can be large, for example the per-segment operators that CombinePlanNode builds. The
  /// execution context of the query must not keep them once the tasks are done, because it can stay reachable after
  /// the query ends.
  @Test
  public void testRunTasksWithDeadlineDoesNotKeepTasksInExecutionContext() {
    ExecutorService baseExecutor = Executors.newCachedThreadPool();
    try (QueryThreadContext threadContext = QueryThreadContext.openForSseTest()) {
      ExecutorService exec = QueryThreadContext.contextAwareExecutorService(baseExecutor);
      AtomicInteger sum = new AtomicInteger(0);
      QueryMultiThreadingUtils.runTasksWithDeadline(5, index -> index, sum::addAndGet, e -> {
      }, exec, System.currentTimeMillis() + 10_000L);
      Assert.assertEquals(sum.get(), 10);
      QueryExecutionContext executionContext = threadContext.getExecutionContext();
      TestUtils.waitForCondition(aVoid -> executionContext.getNumTasks() == 0, 10L, 10_000L,
          "The execution context should not keep the tasks that are done");
    } finally {
      baseExecutor.shutdownNow();
    }
  }
}
