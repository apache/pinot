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

import java.io.IOException;
import java.net.URI;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import javax.annotation.Nullable;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3ServiceClientConfiguration;
import software.amazon.awssdk.services.s3.model.AccessDeniedException;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.S3Exception;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;


/// Tests which S3 errors make [S3PinotFS] refresh its credentials.
public class S3PinotFSCredentialRefreshTest {
  private static final URI OBJECT_URI = URI.create("s3://bucket/key");
  private static final PinotConfiguration CLIENT_CONFIG = new PinotConfiguration(Map.of(
      S3Config.REGION, "us-east-1",
      S3Config.ACCESS_KEY, "access",
      S3Config.SECRET_KEY, "secret",
      S3Config.ENDPOINT, "http://localhost:1"));

  private S3Client _s3Client;

  @BeforeMethod
  public void setUp() {
    _s3Client = mock(S3Client.class);
    when(_s3Client.serviceClientConfiguration()).thenReturn(S3ServiceClientConfiguration.builder()
        .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create("access", "secret")))
        .build());
  }

  @Test
  public void accessDeniedFailsWithoutRefreshingOrClosingTheClient() {
    AccessDeniedException accessDenied = AccessDeniedException.builder()
        .statusCode(403)
        .awsErrorDetails(AwsErrorDetails.builder()
            .errorCode("AccessDenied")
            .errorMessage("User: arn:aws:iam::123456789012:user/reader is not authorized to perform: s3:GetObject")
            .build())
        .build();
    when(_s3Client.getObject(any(GetObjectRequest.class))).thenThrow(accessDenied);
    S3PinotFS s3PinotFS = new S3PinotFS();
    s3PinotFS.init(_s3Client, null, CLIENT_CONFIG);

    Throwable thrown = catchThrowable(() -> s3PinotFS.open(OBJECT_URI));

    verify(_s3Client, never()).close();
    verify(_s3Client, times(1)).getObject(any(GetObjectRequest.class));
    assertThat(thrown).isInstanceOf(IOException.class)
        .hasMessageContaining("GetObjectRequest(Bucket=bucket, Key=key)")
        .hasMessageContaining(accessDenied.getMessage())
        .cause().isSameAs(accessDenied);
  }

  @DataProvider
  public Object[][] errorsThatRefresh() {
    return new Object[][]{
        {s3Exception(403, "InvalidAccessKeyId")},
        {s3Exception(403, null)},
        {(S3Exception) S3Exception.builder().statusCode(403).build()},
        {s3Exception(401, null)}
    };
  }

  @Test(dataProvider = "errorsThatRefresh")
  public void otherAuthErrorsRefreshOnceAndRetry(S3Exception error)
      throws IOException {
    ResponseInputStream<GetObjectResponse> object = mock();
    AtomicInteger refreshes = new AtomicInteger();
    when(_s3Client.getObject(any(GetObjectRequest.class))).thenThrow(error).thenAnswer(invocation -> {
      assertThat(refreshes).as("refreshed before the retry").hasValue(1);
      return object;
    });
    S3PinotFS s3PinotFS = new S3PinotFS() {
      @Override
      public void initOrRefreshS3Client() {
        refreshes.incrementAndGet();
      }
    };
    s3PinotFS.init(_s3Client, null, CLIENT_CONFIG);

    assertThat(s3PinotFS.open(OBJECT_URI)).isSameAs(object);
    assertThat(refreshes).hasValue(1);
    verify(_s3Client, times(2)).getObject(any(GetObjectRequest.class));
  }

  private static S3Exception s3Exception(int statusCode, @Nullable String errorCode) {
    return (S3Exception) S3Exception.builder()
        .statusCode(statusCode)
        .awsErrorDetails(AwsErrorDetails.builder().errorCode(errorCode).build())
        .build();
  }
}
