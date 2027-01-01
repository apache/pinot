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
package org.apache.pinot.query.grpc;

import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.apache.pinot.query.routing.QueryServerInstance;
import org.testng.annotations.Test;

import static org.assertj.core.api.Assertions.assertThat;


public class ReceiverIdentityTest {
  private static final String INSTANCE_A = "Server_a_8098";
  private static final String INSTANCE_B = "Server_b_8098";
  private static final ReceiverIdentity IDENTITY_A = new ReceiverIdentity(INSTANCE_A, "a:8101");

  @Test
  public void testAcceptsRequestsMeantForIt() {
    assertThat(IDENTITY_A.checkTarget(withInstanceIdHash(QueryServerInstance.hashInstanceId(INSTANCE_A)))).isNull();
    // Older senders say nothing, and an unknown receiver (hash 0) is not sent
    assertThat(IDENTITY_A.checkTarget(new Metadata())).isNull();
    assertThat(IDENTITY_A.checkTarget(withInstanceIdHash(0))).isNull();
  }

  @Test
  public void testRejectsRequestsMeantForAnotherInstance() {
    long hashOfB = QueryServerInstance.hashInstanceId(INSTANCE_B);
    String reason = IDENTITY_A.checkTarget(withInstanceIdHash(hashOfB));
    assertThat(reason).contains(Long.toHexString(hashOfB), IDENTITY_A.toString());
  }

  /// About half of all ids hash to a negative number. Its header text must read back as the same hash, or the check
  /// would reject every request for those instances.
  @Test
  public void testNegativeHashRoundTripsThroughHeader() {
    String instanceId = "Server_localhost_8098";
    long hash = QueryServerInstance.hashInstanceId(instanceId);
    assertThat(hash).isNegative();
    Metadata headers = withInstanceIdHash(hash);
    assertThat(headers.get(ReceiverIdentity.TARGET_INSTANCE_ID_HASH_KEY)).isEqualTo("f6cda5a4edb6290e");
    assertThat(new ReceiverIdentity(instanceId, "localhost:8101").checkTarget(headers)).isNull();
  }

  /// A header carries ASCII text only, but the hash of any id is ASCII text.
  @Test
  public void testNonAsciiInstanceId() {
    String instanceId = "Server_café_8098";
    ReceiverIdentity identity = new ReceiverIdentity(instanceId, "café:8101");
    assertThat(identity.checkTarget(withInstanceIdHash(QueryServerInstance.hashInstanceId(instanceId)))).isNull();
    assertThat(identity.checkTarget(withInstanceIdHash(QueryServerInstance.hashInstanceId("Server_cafe_8098"))))
        .isNotNull();
  }

  /// A malformed hash does not come from a Pinot sender: there is nothing to check against.
  @Test
  public void testIgnoresMalformedHash() {
    Metadata headers = new Metadata();
    headers.put(ReceiverIdentity.TARGET_INSTANCE_ID_HASH_KEY, "not-a-hash");
    assertThat(IDENTITY_A.checkTarget(headers)).isNull();
  }

  /// The hash travels between brokers and servers of different versions, so it must never change.
  @Test
  public void testInstanceIdHashIsStable() {
    assertThat(QueryServerInstance.hashInstanceId(INSTANCE_A))
        .isEqualTo(QueryServerInstance.hashInstanceId(new String(INSTANCE_A.toCharArray())));
    assertThat(QueryServerInstance.hashInstanceId("Server_localhost_8098")).isEqualTo(0xf6cda5a4edb6290eL);
  }

  @Test
  public void testRecognizesRejection() {
    Metadata trailers = new Metadata();
    trailers.put(ReceiverIdentity.MISROUTED_TO_KEY, IDENTITY_A.toString());
    StatusRuntimeException rejection = Status.FAILED_PRECONDITION.asRuntimeException(trailers);
    assertThat(ReceiverIdentity.isMisrouted(rejection)).isTrue();
    assertThat(ReceiverIdentity.getMisroutedTo(rejection)).isEqualTo("Server_a_8098 at a:8101");
    assertThat(ReceiverIdentity.isMisrouted(new RuntimeException(rejection))).isTrue();

    // Same status without the trailer, as other failed preconditions would be
    assertThat(ReceiverIdentity.isMisrouted(Status.FAILED_PRECONDITION.asRuntimeException())).isFalse();
    assertThat(ReceiverIdentity.isMisrouted(Status.UNAVAILABLE.asRuntimeException(new Metadata()))).isFalse();
    assertThat(ReceiverIdentity.isMisrouted(new RuntimeException("not a gRPC error"))).isFalse();
    assertThat(ReceiverIdentity.isMisrouted(null)).isFalse();
  }

  private static Metadata withInstanceIdHash(long instanceIdHash) {
    Metadata headers = new Metadata();
    ReceiverIdentity.addTargetInstanceIdHash(headers, instanceIdHash);
    return headers;
  }
}
