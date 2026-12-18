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
package org.apache.pinot.plugin.filesystem;

import com.google.api.client.http.HttpTransport;
import com.google.api.client.http.LowLevelHttpRequest;
import com.google.api.client.http.LowLevelHttpResponse;
import com.google.api.client.testing.http.MockHttpTransport;
import com.google.api.client.testing.http.MockLowLevelHttpRequest;
import com.google.api.client.testing.http.MockLowLevelHttpResponse;
import com.google.api.gax.grpc.GrpcStatusCode;
import com.google.api.gax.rpc.ApiExceptionFactory;
import com.google.auth.Credentials;
import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.auth.oauth2.ImpersonatedCredentials;
import com.google.auth.oauth2.ServiceAccountCredentials;
import io.grpc.Attributes;
import io.grpc.CallCredentials;
import io.grpc.CallOptions;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.SecurityLevel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.auth.MoreCallCredentials;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.stub.ClientCalls;
import java.io.IOException;
import java.io.InputStream;
import java.net.ConnectException;
import java.net.UnknownHostException;
import java.security.KeyPairGenerator;
import java.util.Date;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.SSLHandshakeException;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.apache.pinot.spi.ingestion.error.IngestionSourceErrorAssertions.assertAuth;
import static org.apache.pinot.spi.ingestion.error.IngestionSourceErrorAssertions.assertNotClassified;
import static org.apache.pinot.spi.ingestion.error.IngestionSourceErrorAssertions.assertSourceRead;
import static org.apache.pinot.spi.ingestion.error.IngestionSourceErrorVerdict.TARGET_IDP;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;


public class GoogleCloudSourceErrorClassificationTest {
  private static final String CLOCK_SKEW = "{\"error\":\"invalid_grant\",\"error_description\":\"Invalid JWT: "
      + "Token must be a short-lived token (60 minutes) and in a reasonable timeframe. Check your iat and exp values "
      + "in the JWT claim.\"}";
  private static final String KEY_REVOKED = "{\"error\":\"invalid_grant\",\"error_description\":\"Invalid JWT "
      + "Signature.\"}";

  private static Throwable gax(Status.Code code, String message) {
    return ApiExceptionFactory.createException(message, null, GrpcStatusCode.of(code), false);
  }

  private static final MethodDescriptor.Marshaller<Object> UNUSED = new MethodDescriptor.Marshaller<>() {
    @Override
    public InputStream stream(Object value) {
      throw new UnsupportedOperationException();
    }

    @Override
    public Object parse(InputStream stream) {
      throw new UnsupportedOperationException();
    }
  };
  private static final MethodDescriptor<Object, Object> METHOD = MethodDescriptor.newBuilder(UNUSED, UNUSED)
      .setType(MethodDescriptor.MethodType.UNARY).setFullMethodName("google.pubsub.v1.Subscriber/Pull").build();
  private static final CallCredentials.RequestInfo PULL = new CallCredentials.RequestInfo() {
    @Override
    public MethodDescriptor<?, ?> getMethodDescriptor() {
      return METHOD;
    }

    @Override
    public SecurityLevel getSecurityLevel() {
      return SecurityLevel.PRIVACY_AND_INTEGRITY;
    }

    @Override
    public String getAuthority() {
      return "pubsub.googleapis.com";
    }

    @Override
    public Attributes getTransportAttrs() {
      return Attributes.EMPTY;
    }
  };

  private static Throwable tokenRefreshFailure(String tokenEndpointBody)
      throws Exception {
    return tokenRefreshFailure(tokenEndpoint(400, tokenEndpointBody));
  }

  private static HttpTransport tokenEndpoint(int status, String body) {
    return new MockHttpTransport.Builder().setLowLevelHttpResponse(new MockLowLevelHttpResponse().setStatusCode(status)
        .setContentType("application/json").setContent(body)).build();
  }

  private static Throwable tokenRefreshFailure(HttpTransport tokenEndpoint)
      throws Exception {
    return callFailure(serviceAccount(tokenEndpoint));
  }

  private static ServiceAccountCredentials serviceAccount(HttpTransport tokenEndpoint)
      throws Exception {
    return ServiceAccountCredentials.newBuilder()
        .setClientEmail("fixture@fixture-project.iam.gserviceaccount.com").setPrivateKeyId("fixture")
        .setPrivateKey(KeyPairGenerator.getInstance("RSA").generateKeyPair().getPrivate())
        .setScopes(List.of("https://www.googleapis.com/auth/pubsub"))
        .setHttpTransportFactory(() -> tokenEndpoint)
        .setDefaultRetriesEnabled(false)
        .build();
  }

  private static Throwable impersonationFailure(int status)
      throws Exception {
    GoogleCredentials source =
        GoogleCredentials.create(new AccessToken("fixture-token", new Date(System.currentTimeMillis() + 3_600_000L)));
    ImpersonatedCredentials credentials = ImpersonatedCredentials.newBuilder().setSourceCredentials(source)
        .setTargetPrincipal("target@fixture-project.iam.gserviceaccount.com")
        .setScopes(List.of("https://www.googleapis.com/auth/pubsub"))
        .setHttpTransportFactory(() -> tokenEndpoint(status, "{\"error\":{\"code\":" + status + "}}"))
        .build();
    return callFailure(credentials);
  }

  private static Throwable callFailure(Credentials credentials) {
    AtomicReference<Status> failed = new AtomicReference<>();
    MoreCallCredentials.from(credentials).applyRequestMetadata(PULL, Runnable::run,
        new CallCredentials.MetadataApplier() {
          @Override
          public void apply(Metadata headers) {
          }

          @Override
          public void fail(Status status) {
            failed.set(status);
          }
        });
    assertThat(failed.get()).as("Expected the token refresh to fail").isNotNull();
    return failed.get().asRuntimeException();
  }

  @Test
  public void directRefreshPreservesTheRejection()
      throws Exception {
    ServiceAccountCredentials credentials = serviceAccount(tokenEndpoint(400, KEY_REVOKED));
    IOException failure = catchThrowableOfType(IOException.class, credentials::refreshAccessToken);
    assertThat(assertAuth(failure, null).getCode()).isEqualTo("invalid_grant");
  }

  @DataProvider
  public Object[][] ambiguousTokenErrors() {
    return new Object[][]{
        {"<html>invalid_grant</html>"},
        {"{\"error\":\"INVALID_GRANT\"}"},
        {"{\"error\":\"vendor_error\"}"},
        {"{\"error\":\"invalid_grant\",\"error\":\"server_error\"}"},
        {KEY_REVOKED + " trailing"}
    };
  }

  @Test(dataProvider = "ambiguousTokenErrors")
  public void ambiguousRefreshIsNotARejection(String body)
      throws Exception {
    ServiceAccountCredentials credentials = serviceAccount(tokenEndpoint(400, body));
    assertNotClassified(catchThrowableOfType(IOException.class, credentials::refreshAccessToken));
    assertNotClassified(tokenRefreshFailure(tokenEndpoint(400, body)));
  }

  @Test
  public void rejectedTokenIsAuth()
      throws Exception {
    assertThat(assertAuth(tokenRefreshFailure(KEY_REVOKED), null).getCode()).isEqualTo("invalid_grant");
    assertAuth(tokenRefreshFailure(CLOCK_SKEW), null);
  }

  @DataProvider
  public Object[][] unavailableTokenEndpoint() {
    return new Object[][]{
        {404, KEY_REVOKED},
        {408, KEY_REVOKED},
        {429, KEY_REVOKED},
        {503, KEY_REVOKED},
        {400, "{\"error\":\"server_error\"}"},
        {400, "{\"error\":\"temporarily_unavailable\"}"}
    };
  }

  @Test(dataProvider = "unavailableTokenEndpoint")
  public void tokenRefreshAppliesEndpointStatusAndOAuthError(int status, String body)
      throws Exception {
    ServiceAccountCredentials credentials = serviceAccount(tokenEndpoint(status, body));
    assertSourceRead(catchThrowableOfType(IOException.class, credentials::refreshAccessToken), TARGET_IDP);
    assertSourceRead(tokenRefreshFailure(tokenEndpoint(status, body)), TARGET_IDP);
  }

  @Test
  public void tokenEndpointThatNeverAnsweredIsSourceRead()
      throws Exception {
    HttpTransport unreachable = new MockHttpTransport() {
      @Override
      public LowLevelHttpRequest buildRequest(String method, String url) {
        return new MockLowLevelHttpRequest(url) {
          @Override
          public LowLevelHttpResponse execute()
              throws IOException {
            throw new ConnectException("Connection refused");
          }
        };
      }
    };
    assertSourceRead(tokenRefreshFailure(unreachable), null);
    assertSourceRead(impersonationFailure(404), TARGET_IDP);
    assertThat(assertSourceRead(impersonationFailure(503), TARGET_IDP).getCode()).isEqualTo("503");
    assertAuth(impersonationFailure(403), null);
    assertSourceRead(Status.UNAUTHENTICATED.withCause(new IOException(
        "ComputeEngineCredentials cannot find the metadata server.", new UnknownHostException(
            "metadata.google.internal"))).asRuntimeException(), TARGET_IDP);
  }

  @Test
  public void tokenEndpointThatFailedIsSourceRead()
      throws Exception {
    for (int status : new int[]{502, 504, 500, 503}) {
      assertSourceRead(tokenRefreshFailure(tokenEndpoint(status, "Bad Gateway")), TARGET_IDP);
    }
  }

  @Test
  public void permissionDenied() {
    assertAuth(new RuntimeException("Failed to create a subscription", gax(Status.Code.PERMISSION_DENIED,
        "User not authorized to perform this action.")), null);
    assertAuth(Status.PERMISSION_DENIED.withDescription("Request is prohibited by organization's policy")
        .asRuntimeException(), null);
  }

  @Test
  public void peerRejectingOurCertificateBeneathUnavailable() {
    assertAuth(Status.UNAVAILABLE.withCause(new SSLHandshakeException("Received fatal alert: bad_certificate"))
        .asRuntimeException(), null);
    assertSourceRead(Status.UNAVAILABLE.withCause(new SSLHandshakeException("Received fatal alert: handshake_failure"))
        .asRuntimeException(), null);
  }

  @Test
  public void missingOrDeniedProject() {
    assertNotClassified(gax(Status.Code.NOT_FOUND, "Requested project not found or user does not have access to it."));
  }

  @Test
  public void sourceCannotServeUs() {
    assertNotClassified(gax(Status.Code.NOT_FOUND, "Resource not found (resource=events)."));
    assertSourceRead(gax(Status.Code.FAILED_PRECONDITION, "The resulting snapshot would expire in less than 1 hour"),
        null);
    assertSourceRead(gax(Status.Code.RESOURCE_EXHAUSTED, "Quota exceeded"), null);
    assertSourceRead(Status.UNAVAILABLE.withCause(new ConnectException()).asRuntimeException(), null);
    assertSourceRead(gax(Status.Code.DEADLINE_EXCEEDED, "Deadline exceeded"), null);
    assertSourceRead(gax(Status.Code.INVALID_ARGUMENT, "Invalid resource name"), null);
  }

  @Test
  public void unavailableCannotDistinguishLocalShutdownFromAnOutage() {
    ManagedChannel channel = InProcessChannelBuilder.forName("closed").directExecutor().build();
    channel.shutdown();
    StatusRuntimeException failure = catchThrowableOfType(StatusRuntimeException.class,
        () -> ClientCalls.blockingUnaryCall(channel, METHOD, CallOptions.DEFAULT, new Object()));
    assertThat(failure.getStatus().getCode()).isEqualTo(Status.Code.UNAVAILABLE);
    assertNotClassified(failure);
    assertNotClassified(Status.UNAVAILABLE.withDescription(failure.getStatus().getDescription()).asException());
    assertNotClassified(gax(Status.Code.UNAVAILABLE, "io exception"));
  }

  @Test
  public void ourCancellationIsNotClassified() {
    assertNotClassified(gax(Status.Code.CANCELLED, "Call cancelled"));
  }
}
