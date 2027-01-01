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
package org.apache.pinot.query.mailbox;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import org.apache.pinot.common.datatable.StatMap;
import org.apache.pinot.common.utils.DataSchema;
import org.apache.pinot.common.utils.DataSchema.ColumnDataType;
import org.apache.pinot.core.data.table.Record;
import org.apache.pinot.core.data.table.SimpleIndexedTable;
import org.apache.pinot.core.query.request.context.QueryContext;
import org.apache.pinot.core.query.request.context.utils.QueryContextConverterUtils;
import org.apache.pinot.query.runtime.blocks.ErrorMseBlock;
import org.apache.pinot.query.runtime.blocks.RowHeapDataBlock;
import org.apache.pinot.query.runtime.operator.MailboxSendOperator;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.apache.pinot.spi.exception.QueryException;
import org.apache.pinot.spi.exception.TerminationException;
import org.apache.pinot.spi.query.QueryThreadContext;
import org.mockito.Mockito;
import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;


public class InMemorySendingMailboxTest {

  @Test(dataProvider = "cancellationErrors")
  public void cancelPreservesQueryErrorCode(Exception exception, QueryErrorCode expectedCode, String expectedMessage) {
    ReceivingMailbox receivingMailbox = new ReceivingMailbox("test-mailbox", 1);
    receivingMailbox.registeredReader(mock(ReceivingMailbox.Reader.class));
    MailboxService mailboxService = mock(MailboxService.class);
    when(mailboxService.getReceivingMailbox("test-mailbox")).thenReturn(receivingMailbox);
    InMemorySendingMailbox mailbox = new InMemorySendingMailbox("test-mailbox", mailboxService, Long.MAX_VALUE,
        new StatMap<>(MailboxSendOperator.StatKey.class));

    mailbox.cancel(exception);

    ErrorMseBlock errorBlock = (ErrorMseBlock) receivingMailbox.poll().getBlock();
    assertEquals(errorBlock.getErrorMessages(), Map.of(expectedCode, expectedMessage));
  }

  @DataProvider(name = "cancellationErrors")
  public Object[][] cancellationErrors() {
    return new Object[][]{
        {new QueryException(QueryErrorCode.SERVER_RESOURCE_LIMIT_EXCEEDED, "CPU limit"),
            QueryErrorCode.SERVER_RESOURCE_LIMIT_EXCEEDED, "CPU limit"},
        {new TerminationException(QueryErrorCode.EXECUTION_TIMEOUT, "execution timed out"),
            QueryErrorCode.EXECUTION_TIMEOUT, "execution timed out"},
        {new QueryException(QueryErrorCode.EXECUTION_TIMEOUT, (String) null),
            QueryErrorCode.EXECUTION_TIMEOUT, "Unknown"},
        {new RuntimeException("ordinary cancellation"), QueryErrorCode.QUERY_CANCELLATION,
            "Cancelled by sender with exception: ordinary cancellation"},
        {null, QueryErrorCode.QUERY_CANCELLATION, "Cancelled by sender with exception: Unknown"}
    };
  }

  @Test
  public void sendDataThrowsWhenQueryTerminated() {
    MailboxService mailboxService = Mockito.mock(MailboxService.class);
    InMemorySendingMailbox mailbox = new InMemorySendingMailbox("test-mailbox", mailboxService, Long.MAX_VALUE,
        new StatMap<>(MailboxSendOperator.StatKey.class));
    RowHeapDataBlock block = new RowHeapDataBlock(List.<Object[]>of(new Object[]{"val"}),
        new DataSchema(new String[]{"foo"}, new DataSchema.ColumnDataType[]{DataSchema.ColumnDataType.STRING}));

    try (QueryThreadContext ctx = QueryThreadContext.openForMseTest()) {
      ctx.getExecutionContext().terminate(QueryErrorCode.SERVER_RESOURCE_LIMIT_EXCEEDED, "test");

      // Termination check at the top of send(MseBlock.Data) fires before the mailbox service is touched.
      Assert.assertThrows(TerminationException.class, () -> mailbox.send(block));
      Mockito.verifyNoInteractions(mailboxService);
    }
  }

  @Test
  public void queuedTopKDoesNotRetainDiscardedGroups() {
    QueryContext query = QueryContextConverterUtils.getQueryContext(
        "SELECT k, COUNT(*) FROM tbl GROUP BY k ORDER BY k DESC LIMIT 1");
    DataSchema schema = new DataSchema(new String[]{"k", "count(*)"},
        new ColumnDataType[]{ColumnDataType.INT, ColumnDataType.LONG});
    SimpleIndexedTable table = new SimpleIndexedTable(schema, false, query, 1, Integer.MAX_VALUE, Integer.MAX_VALUE,
        1024, mock(ExecutorService.class));
    for (int i = 0; i < 1024; i++) {
      table.upsert(new Record(new Object[]{i, 1L}));
    }
    table.finish(true);
    RowHeapDataBlock block = new RowHeapDataBlock(table, schema, query.getAggregationFunctions());
    assertTrue(block.isTableBacked());
    assertEquals(block.getNumRows(), 1);

    ReceivingMailbox receiver = new ReceivingMailbox("test-mailbox", 1);
    receiver.registeredReader(mock(ReceivingMailbox.Reader.class));
    MailboxService service = mock(MailboxService.class);
    when(service.getReceivingMailbox("test-mailbox")).thenReturn(receiver);
    InMemorySendingMailbox sender = new InMemorySendingMailbox("test-mailbox", service, Long.MAX_VALUE,
        new StatMap<>(MailboxSendOperator.StatKey.class));
    sender.send(block);

    assertFalse(block.isTableBacked());
    assertSame(receiver.poll().getBlock(), block);
    assertEquals(block.getRowIterator().next(), new Object[]{1023, 1L});
  }

  @Test
  public void deliversBlocksByReference() {
    InMemorySendingMailbox mailbox =
        new InMemorySendingMailbox("test-mailbox", Mockito.mock(MailboxService.class), Long.MAX_VALUE,
            new StatMap<>(MailboxSendOperator.StatKey.class));

    // Blocks are offered to the receiving mailbox as they are, so senders that share one block between mailboxes
    // must give this one a copy. See BroadcastExchange.
    Assert.assertTrue(mailbox.deliversByReference());
    Assert.assertTrue(mailbox.isLocal());
  }
}
