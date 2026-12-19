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
package org.apache.pinot.plugin.stream.kinesis;

import java.io.IOException;
import java.io.InputStream;
import java.net.ConnectException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.net.UnknownHostException;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.net.ssl.SSLHandshakeException;
import org.testng.annotations.Test;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.exception.AbortedException;
import software.amazon.awssdk.core.exception.ApiCallTimeoutException;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.core.exception.SdkServiceException;
import software.amazon.awssdk.http.apache.ApacheHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.kinesis.KinesisClient;
import software.amazon.awssdk.services.kinesis.model.AccessDeniedException;
import software.amazon.awssdk.services.kinesis.model.ExpiredIteratorException;
import software.amazon.awssdk.services.kinesis.model.KinesisException;
import software.amazon.awssdk.services.kinesis.model.KmsAccessDeniedException;
import software.amazon.awssdk.services.kinesis.model.KmsDisabledException;
import software.amazon.awssdk.services.kinesis.model.KmsInvalidStateException;
import software.amazon.awssdk.services.kinesis.model.KmsNotFoundException;
import software.amazon.awssdk.services.kinesis.model.KmsOptInRequiredException;
import software.amazon.awssdk.services.kinesis.model.KmsThrottlingException;
import software.amazon.awssdk.services.kinesis.model.LimitExceededException;
import software.amazon.awssdk.services.kinesis.model.ProvisionedThroughputExceededException;
import software.amazon.awssdk.services.kinesis.model.ResourceInUseException;
import software.amazon.awssdk.services.kinesis.model.ResourceNotFoundException;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.model.RegionDisabledException;
import software.amazon.awssdk.services.sts.model.StsException;

import static org.apache.pinot.spi.ingestion.error.IngestionSourceErrorAssertions.assertAuth;
import static org.apache.pinot.spi.ingestion.error.IngestionSourceErrorAssertions.assertNotClassified;
import static org.apache.pinot.spi.ingestion.error.IngestionSourceErrorAssertions.assertSourceRead;
import static org.apache.pinot.spi.ingestion.error.IngestionSourceErrorVerdict.TARGET_KMS;
import static org.apache.pinot.spi.ingestion.error.IngestionSourceErrorVerdict.TARGET_STS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;


public class KinesisSourceErrorClassificationTest {

  private static AwsErrorDetails details(String service, String code) {
    return AwsErrorDetails.builder().serviceName(service).errorCode(code).build();
  }

  private static KinesisException kinesis(String code, String message) {
    return (KinesisException) KinesisException.builder().awsErrorDetails(details("Kinesis", code)).statusCode(400)
        .message(message).build();
  }

  private static StsException sts(String code, int status, String message) {
    return (StsException) StsException.builder().awsErrorDetails(details("Sts", code)).statusCode(status)
        .message(message).build();
  }

  private static Throwable underPinot(Throwable failure) {
    return new RuntimeException("Pinot wrapper", failure);
  }

  @Test
  public void permissionDenied() {
    assertAuth(KinesisException.builder().awsErrorDetails(details("Kinesis", "Forbidden"))
        .statusCode(403).message("Forbidden").build(), null);
    assertAuth(underPinot(AccessDeniedException.builder().awsErrorDetails(details("Kinesis", "AccessDeniedException"))
            .statusCode(400).message("User: arn is not authorized to perform: kinesis:GetRecords on resource: stream")
            .build()), null);
    assertAuth(kinesis("AccessDeniedException", "User: arn is not authorized to perform: kms:Decrypt on resource: "
        + "key"), null);
    assertAuth(kinesis("AccessDeniedException", "The ciphertext refers to a customer master key that does not exist, "
            + "does not exist in this region, or you are not allowed to access."),
        null);
  }

  @Test
  public void keyThatEncryptsTheStream() {
    assertAuth(KmsAccessDeniedException.builder().awsErrorDetails(details("Kinesis", "KMSAccessDeniedException"))
        .statusCode(400).message("denied").build(), TARGET_KMS);
    assertAuth(KmsOptInRequiredException.builder().awsErrorDetails(details("Kinesis", "KMSOptInRequired"))
        .statusCode(400).message("opt in").build(), TARGET_KMS);
    assertSourceRead(KmsDisabledException.builder().awsErrorDetails(details("Kinesis", "KMSDisabledException"))
        .statusCode(400).message("disabled").build(), TARGET_KMS);
    assertSourceRead(KmsInvalidStateException.builder()
        .awsErrorDetails(details("Kinesis", "KMSInvalidStateException")).statusCode(400).message("pending deletion")
        .build(), TARGET_KMS);
    assertSourceRead(KmsNotFoundException.builder().awsErrorDetails(details("Kinesis", "KMSNotFoundException"))
        .statusCode(400).message("not found").build(), TARGET_KMS);
    assertSourceRead(KmsThrottlingException.builder().awsErrorDetails(details("Kinesis", "KMSThrottlingException"))
        .statusCode(400).message("throttled").build(), TARGET_KMS);
  }

  @Test
  public void credentialCodesAreAuthWhoeverOwnsTheCredential() {
    assertAuth(underPinot(kinesis("UnrecognizedClientException",
        "The security token included in the request is invalid.")), null);
    assertAuth(kinesis("InvalidSignatureException",
            "The request signature we calculated does not match the signature you provided."),
        null);
    assertAuth(kinesis("ExpiredTokenException", "The security token has expired."),
        null);
    assertAuth(kinesis("InvalidSignatureException",
            "Signature expired: 20260101T000000Z is now earlier than 20260101T000500Z"),
        null);
    assertAuth(kinesis("RequestExpired", "Request has expired."), null);
  }

  @Test
  public void assumeRole() {
    Throwable trustDenied = sts("AccessDenied", 403,
        "User: arn:aws:sts::000000000000:assumed-role/node/i-0 is not authorized to perform: sts:AssumeRole on "
            + "resource: arn:aws:iam::111111111111:role/table");
    assertAuth(underPinot(trustDenied), TARGET_STS);
    assertAuth(sts("InvalidClientTokenId", 403, "The security token included in the request is invalid."),
        TARGET_STS);
    assertAuth(RegionDisabledException.builder().awsErrorDetails(details("Sts", "RegionDisabledException"))
        .statusCode(403).message("STS is not activated in this region").build(),
        TARGET_STS);
    assertAuth(sts("AccessDenied", 403, "Not authorized to perform sts:AssumeRoleWithWebIdentity"),
        TARGET_STS);
    assertAuth(sts("InvalidIdentityToken", 400, "No OpenIDConnect provider found in your account for https://oidc"),
        TARGET_STS);
    assertAuth(sts("ValidationError", 400, "The requested DurationSeconds exceeds the MaxSessionDuration"),
        TARGET_STS);
    assertSourceRead(sts("IDPCommunicationError", 400, "The IdP could not be contacted"), TARGET_STS);
  }

  @Test
  public void streamCannotServeUs() {
    assertSourceRead(underPinot(ResourceNotFoundException.builder()
        .awsErrorDetails(details("Kinesis", "ResourceNotFoundException")).statusCode(400)
        .message("Stream events under account 000000000000 not found.").build()), null);
    assertSourceRead(ResourceInUseException.builder().awsErrorDetails(details("Kinesis", "ResourceInUseException"))
        .statusCode(400).message("Stream events is being updated").build(), null);
    assertSourceRead(ProvisionedThroughputExceededException.builder()
        .awsErrorDetails(details("Kinesis", "ProvisionedThroughputExceededException")).statusCode(400)
        .message("Rate exceeded").build(), null);
    assertSourceRead(LimitExceededException.builder().awsErrorDetails(details("Kinesis", "LimitExceededException"))
        .statusCode(400).message("Rate exceeded").build(), null);
    assertSourceRead(kinesis("InternalFailure", "internal"), null);
    assertSourceRead(KinesisException.builder().awsErrorDetails(details("Kinesis", "SomethingNew")).statusCode(503)
        .message("unavailable").build(), null);
  }

  @Test
  public void accessTheSourceDisabledIsAuthorization() {
    assertAuth(AwsServiceException.builder().awsErrorDetails(details("S3", "AllAccessDisabled")).statusCode(403)
        .message("All access to this Amazon S3 resource has been disabled.").build(),
        null);
    assertAuth(AwsServiceException.builder().awsErrorDetails(details("S3", "InvalidPayer")).statusCode(403)
        .message("All access to this object has been disabled.").build(), null);
  }

  @Test
  public void glueCodesKeyOnTheCodeNotTheStatus() {
    assertNotClassified(AwsServiceException.builder().awsErrorDetails(details("Glue", "GlueEncryptionException"))
        .statusCode(400).message("Encryption failure").build());
    assertAuth(AwsServiceException.builder().awsErrorDetails(details("Glue", "AccessDeniedException"))
        .statusCode(400).message("denied").build(), null);
    assertSourceRead(AwsServiceException.builder().awsErrorDetails(details("Glue", "EntityNotFoundException"))
        .statusCode(400).message("Schema version is not found.").build(), null);
    assertSourceRead(AwsServiceException.builder().awsErrorDetails(details("Glue", "ThrottlingException"))
        .statusCode(400).message("Rate exceeded").build(), null);
  }

  @Test
  public void invalidRequestOrExpiredIteratorIsSourceRead() {
    assertSourceRead(kinesis("RequestTimeout", "Request timed out"), null);
    assertSourceRead(ExpiredIteratorException.builder()
        .awsErrorDetails(details("Kinesis", "ExpiredIteratorException")).statusCode(400).message("expired").build(),
        null);
    assertSourceRead(kinesis("InvalidArgumentException", "did not come from this stream"), null);
  }

  @Test
  public void clientSideFailures() {
    assertSourceRead(SdkClientException.create("Failed to load credentials from IMDS.",
        SdkServiceException.builder().statusCode(404).message("Not Found").build()), null);
    assertNotClassified(underPinot(SdkClientException.create(
        "Unable to load credentials from any of the providers in the chain AwsCredentialsProviderChain")));
    assertNotClassified(SdkClientException.create("Failed to load credentials from IMDS.",
        new IOException("Unable to parse the credentials response")));
    assertThat(assertSourceRead(SdkClientException.create("Failed to load credentials from IMDS.",
        new SocketTimeoutException("Connect timed out")), null).getCode()).isEqualTo("SocketTimeoutException");
    assertThat(assertSourceRead(SdkClientException.create("Failed to load credentials from metadata service.",
        new ConnectException("Connection refused")), null).getCode()).isEqualTo("ConnectException");
    assertThat(assertSourceRead(SdkClientException.create("Failed to load credentials from IMDS.",
        SdkServiceException.builder().statusCode(500).message("Internal Server Error").build()), null)
        .getCode()).isEqualTo("500");
    assertSourceRead(SdkClientException.create("Unable to execute HTTP request",
        new ConnectException("Connect to 169.254.169.254:80 [/169.254.169.254] failed: Connection refused")), null);
    assertNotClassified(AbortedException.create("Thread was interrupted"));
    assertSourceRead(underPinot(SdkClientException.create("Unable to execute HTTP request: kinesis.example",
        new UnknownHostException("kinesis.us-east-1.amazonaws.example"))), null);
    assertSourceRead(ApiCallTimeoutException.create(5000), null);
    assertAuth(SdkClientException.create("Unable to execute HTTP request",
        new SSLHandshakeException("Received fatal alert: bad_certificate")),
        null);
  }

  private static ServerSocket droppingEndpoint()
      throws IOException {
    ServerSocket endpoint = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
    Thread dropper = new Thread(() -> {
      while (true) {
        try (Socket connection = endpoint.accept(); InputStream request = connection.getInputStream()) {
          readRequest(request);
        } catch (IOException e) {
          if (endpoint.isClosed()) {
            return;
          }
        }
      }
    });
    dropper.setDaemon(true);
    dropper.start();
    return endpoint;
  }

  private static void readRequest(InputStream request)
      throws IOException {
    StringBuilder headers = new StringBuilder();
    while (headers.indexOf("\r\n\r\n") < 0) {
      int b = request.read();
      if (b < 0) {
        return;
      }
      headers.append((char) b);
    }
    Matcher contentLength = CONTENT_LENGTH.matcher(headers);
    long remaining = contentLength.find() ? Long.parseLong(contentLength.group(1)) : 0;
    while (remaining > 0 && request.read() >= 0) {
      remaining--;
    }
  }

  private static final Pattern CONTENT_LENGTH =
      Pattern.compile("(?i)\r\ncontent-length:\\s*(\\d+)");

  private static boolean hasCause(Throwable failure, String className) {
    for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
      if (cause.getClass().getName().equals(className)) {
        return true;
      }
    }
    return false;
  }

  @Test
  public void requestTimeoutWithoutAnErrorCodeIsSourceRead() {
    assertSourceRead(KinesisException.builder().statusCode(408).message("Request Timeout").build(), null);
  }

  @Test
  @SuppressWarnings("deprecation")
  public void endpointThatClosesWithoutAnsweringIsSourceRead()
      throws IOException {
    try (ServerSocket endpoint = droppingEndpoint();
        KinesisClient kinesis = KinesisClient.builder()
            .endpointOverride(URI.create("http://127.0.0.1:" + endpoint.getLocalPort()))
            .region(Region.US_EAST_1)
            .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create("test", "test")))
            .httpClientBuilder(ApacheHttpClient.builder())
            .build();
        StsClient sts = StsClient.builder()
            .endpointOverride(URI.create("http://127.0.0.1:" + endpoint.getLocalPort()))
            .region(Region.US_EAST_1)
            .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create("test", "test")))
            .build()) {
      SdkClientException kinesisFailure = catchThrowableOfType(SdkClientException.class,
          () -> kinesis.listShards(request -> request.streamName("stream")));
      assertThat(hasCause(kinesisFailure, "org.apache.http.NoHttpResponseException")).isTrue();
      assertThat(assertSourceRead(underPinot(kinesisFailure), null).getCode()).isEqualTo("NoHttpResponseException");

      SdkClientException stsFailure = catchThrowableOfType(SdkClientException.class, sts::getCallerIdentity);
      assertThat(hasCause(stsFailure, "org.apache.hc.core5.http.NoHttpResponseException")).isTrue();
      assertThat(assertSourceRead(underPinot(stsFailure), null).getCode()).isEqualTo("NoHttpResponseException");
    }
  }

  @Test
  public void retryRecordsAreNotNetworkFailures() {
    Throwable cancelled = AbortedException.create("Thread was interrupted");
    cancelled.addSuppressed(SdkClientException.create("Request attempt 1 failure: Unable to execute HTTP request"));
    cancelled.addSuppressed(SdkClientException.create("Request attempt 2 failure: Connect timed out"));
    assertNotClassified(cancelled);
  }
}
