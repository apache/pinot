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
package org.apache.pinot.client;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import org.mockito.Mockito;
import org.testng.Assert;
import org.testng.annotations.Test;


/// Tests for prepared statement escaping
public class PreparedStatementTest {
  private final DummyPinotClientTransport _dummyPinotClientTransport = new DummyPinotClientTransport();

  @Test
  public void testPreparedStatementWithDynamicBroker() {
    // Create a connection with dynamic broker selector.
    BrokerSelector mockBrokerSelector = Mockito.mock(BrokerSelector.class);
    Mockito.when(mockBrokerSelector.selectBroker(Mockito.anyString()))
        .thenAnswer(i -> i.getArgument(0));
    Connection connection = new Connection(mockBrokerSelector, _dummyPinotClientTransport);

    PreparedStatement preparedStatement = connection.prepareStatement("SELECT foo FROM bar WHERE baz = ?");
    preparedStatement.setString(0, "'hello'");
    preparedStatement.execute();
    Assert.assertEquals("SELECT foo FROM bar WHERE baz = '''hello'''", _dummyPinotClientTransport.getLastQuery());
    Assert.assertEquals("bar", _dummyPinotClientTransport.getLastBrokerAddress());

    preparedStatement = connection.prepareStatement("SELECT bar FROM foo WHERE baz = ?");
    preparedStatement.setString(0, "'world'");
    preparedStatement.executeAsync();
    Assert.assertEquals("SELECT bar FROM foo WHERE baz = '''world'''", _dummyPinotClientTransport.getLastQuery());
    Assert.assertEquals("foo", _dummyPinotClientTransport.getLastBrokerAddress());
  }

  @Test
  public void testPreparedStatementEscaping() {
    // Create a prepared statement that has to quote a string appropriately
    Connection connection =
        ConnectionFactory.fromHostList(List.of("dummy"), _dummyPinotClientTransport);
    PreparedStatement preparedStatement = connection.prepareStatement("SELECT foo FROM bar WHERE baz = ?");
    preparedStatement.setString(0, "'hello'");
    preparedStatement.execute();

    // Check that the query sent is appropriately escaped
    Assert.assertEquals("SELECT foo FROM bar WHERE baz = '''hello'''", _dummyPinotClientTransport.getLastQuery());
  }

  @Test
  public void testParameterContainingQuestionMarkDoesNotShiftLaterParameters() {
    PreparedStatement preparedStatement = prepareStatement("SELECT * FROM myTable WHERE team IN (?, ?, ?)");
    preparedStatement.setString(0, "abc");
    preparedStatement.setString(1, "pqr with (?)");
    preparedStatement.setString(2, "xyz");
    preparedStatement.execute();

    Assert.assertEquals(_dummyPinotClientTransport.getLastQuery(),
        "SELECT * FROM myTable WHERE team IN ('abc', 'pqr with (?)', 'xyz')");
  }

  @Test
  public void testQuestionMarkParameterFollowedByNumericParameter() {
    PreparedStatement preparedStatement = prepareStatement("SELECT * FROM myTable WHERE title LIKE ? AND id = ?");
    preparedStatement.setString(0, "%?%");
    preparedStatement.setLong(1, 42L);
    preparedStatement.execute();

    Assert.assertEquals(_dummyPinotClientTransport.getLastQuery(),
        "SELECT * FROM myTable WHERE title LIKE '%?%' AND id = 42");
  }

  @Test
  public void testParameterContainingDollarSign() {
    PreparedStatement preparedStatement = prepareStatement("SELECT * FROM myTable WHERE price = ?");
    preparedStatement.setString(0, "$8.00");
    preparedStatement.execute();

    Assert.assertEquals(_dummyPinotClientTransport.getLastQuery(), "SELECT * FROM myTable WHERE price = '$8.00'");
  }

  @Test
  public void testParametersContainingRegexReplacementSyntaxAndQuotes() {
    PreparedStatement preparedStatement = prepareStatement("SELECT * FROM myTable WHERE a = ? AND b = ? AND c = ?");
    preparedStatement.setString(0, "$1");
    preparedStatement.setString(1, "C:\\temp\\");
    preparedStatement.setString(2, "it's \"quoted\" \\$0 ?");
    preparedStatement.execute();

    Assert.assertEquals(_dummyPinotClientTransport.getLastQuery(),
        "SELECT * FROM myTable WHERE a = '$1' AND b = 'C:\\temp\\' AND c = 'it''s \"quoted\" \\$0 ?'");
  }

  @Test
  public void testMissingParameterNamesIndex() {
    PreparedStatement preparedStatement = prepareStatement("SELECT * FROM myTable WHERE a = ? AND b = ?");
    preparedStatement.setString(0, "x");

    PinotClientException exception = Assert.expectThrows(PinotClientException.class, preparedStatement::execute);
    Assert.assertEquals(exception.getMessage(), "No value set for parameter at index 1");
  }

  private PreparedStatement prepareStatement(String query) {
    return ConnectionFactory.fromHostList(List.of("dummy"), _dummyPinotClientTransport).prepareStatement(query);
  }

  static class DummyPinotClientTransport implements PinotClientTransport {
    private String _lastBrokerAddress;
    private String _lastQuery;

    @Override
    public BrokerResponse executeQuery(String brokerAddress, String query)
        throws PinotClientException {
      _lastBrokerAddress = brokerAddress;
      _lastQuery = query;
      return BrokerResponse.empty();
    }

    @Override
    public CompletableFuture<BrokerResponse> executeQueryAsync(String brokerAddress, String query)
        throws PinotClientException {
      return CompletableFuture.completedFuture(executeQuery(brokerAddress, query));
    }

    public String getLastQuery() {
      return _lastQuery;
    }

    public String getLastBrokerAddress() {
      return _lastBrokerAddress;
    }

    @Override
    public void close()
        throws PinotClientException {
    }
  }

  class DummyPinotClientTransportFactory implements PinotClientTransportFactory {
    @Override
    public PinotClientTransport buildTransport() {
      return _dummyPinotClientTransport;
    }
  }
}
