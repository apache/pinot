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
package org.apache.pinot.plugin.stream.pulsar;

import java.net.ConnectException;
import org.apache.pinot.spi.ingestion.error.IngestionSourceErrorCategory;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.PulsarClientException;
import org.testng.annotations.Test;

import static org.apache.pinot.spi.ingestion.error.IngestionSourceErrorAssertions.assertAuth;
import static org.apache.pinot.spi.ingestion.error.IngestionSourceErrorAssertions.assertNotClassified;
import static org.apache.pinot.spi.ingestion.error.IngestionSourceErrorAssertions.assertSourceRead;
import static org.apache.pinot.spi.ingestion.error.IngestionSourceErrorAssertions.classify;
import static org.apache.pinot.spi.ingestion.error.IngestionSourceErrorVerdict.TARGET_ADMIN;
import static org.apache.pinot.spi.ingestion.error.IngestionSourceErrorVerdict.TARGET_BROKER;
import static org.apache.pinot.spi.ingestion.error.IngestionSourceErrorVerdict.TARGET_IDP;
import static org.assertj.core.api.Assertions.assertThat;


public class PulsarSourceErrorClassificationTest {
  private static Throwable underPinot(Throwable failure) {
    return new RuntimeException("Pinot wrapper", new RuntimeException("Caught exception while creating Pulsar "
        + "reader", failure));
  }

  @Test
  public void authenticationExceptionCanAlsoHideATransportOrParsingFailure() {
    for (String message : new String[]{"Failed to authenticate", "Unable to retrieve OAuth 2.0 server metadata",
        "Unable to obtain an access token: Client authentication failed (invalid_client)",
        "Unable to obtain an access token: Failed to perform HTTP request. res: 503",
        "Unable to obtain an access token: null (vendor (server_error)",
        "Unable to obtain an access token: " + " (x".repeat(20_000)}) {
      assertNotClassified(underPinot(new PulsarClientException.AuthenticationException(message)));
      assertNotClassified(new org.apache.pulsar.client.api.v5.PulsarClientException.AuthenticationException(message));
    }
  }

  @Test
  public void clientSideFailures() {
    assertNotClassified(new PulsarClientException.AuthenticationException("Unable to read private key: no such file"));
    assertAuth(new PulsarClientException.UnsupportedAuthenticationException("bad auth plugin"),
        null);
    assertSourceRead(new PulsarClientException.GettingAuthenticationDataException(
        new ConnectException("Connection refused")), TARGET_IDP);
    assertSourceRead(new PulsarClientException.InvalidConfigurationException("bad config"), null);
    assertSourceRead(new PulsarClientException.InvalidServiceURL("Invalid service URL", null), null);
    assertSourceRead(new PulsarClientException.InvalidTopicNameException("bad topic"), null);
    assertSourceRead(new PulsarClientException.TooManyRequestsException("Requests number out of config: 50000"),
        null);
    assertNotClassified(new PulsarClientException.AlreadyClosedException("Client already closed"));
  }

  @Test
  public void topicPermissionDenied() {
    assertAuth(underPinot(new PulsarClientException.AuthorizationException(
            "Client is not authorized to Get Partition Metadata")), TARGET_BROKER);
  }

  @Test
  public void brokerCannotServeUs() {
    assertSourceRead(underPinot(new PulsarClientException.TopicDoesNotExistException("Topic not found")),
        TARGET_BROKER);
    assertSourceRead(new PulsarClientException.ServiceNotReadyException("bundle unloading"), TARGET_BROKER);
    assertSourceRead(new PulsarClientException.TooManyRequestsException("lookup throttled"), null);
    assertSourceRead(new PulsarClientException.TimeoutException("could not get the last message id"), TARGET_BROKER);
    assertSourceRead(new PulsarClientException.NotFoundException("Not found: lookup"), TARGET_BROKER);
    assertSourceRead(new PulsarClientException.ConnectException("Disconnected from server at broker:6650"),
        TARGET_BROKER);
    assertSourceRead(new PulsarClientException.ConsumerBusyException("Exclusive consumer is already connected"),
        TARGET_BROKER);
    assertSourceRead(new PulsarClientException.NotAllowedException("Subscription type not allowed"), TARGET_BROKER);
    assertNotClassified(new PulsarClientException("Connection already closed"));
  }

  @Test
  public void baseClassAloneDefersToItsCause() {
    Throwable connect = new PulsarClientException(new ConnectException("Connection refused"));
    assertThat(classify(connect).getCategory()).isEqualTo(IngestionSourceErrorCategory.SOURCE_READ);
    assertNotClassified(new PulsarClientException("HTTP get request failed: Forbidden"));
  }

  @Test
  public void adminStatusTellsAuthenticationFromAuthorization() {
    assertAuth(new PulsarAdminException.NotAuthorizedException(null, "Unauthorized", 401),
        TARGET_ADMIN);
    assertAuth(new PulsarAdminException.NotAuthorizedException(null, "Forbidden", 403),
        TARGET_ADMIN);
    assertSourceRead(new PulsarAdminException.NotFoundException(null, "Schema not found", 404), TARGET_ADMIN);
    assertSourceRead(new PulsarAdminException.ServerSideErrorException(null, "unavailable", "", 503), TARGET_ADMIN);
    assertSourceRead(new PulsarAdminException(null, "Request Timeout", 408), TARGET_ADMIN);
    assertNotClassified(new PulsarAdminException(new IllegalStateException("Client instance has been closed.")));
  }
}
