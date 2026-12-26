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
package org.apache.pinot.plugin.stream.kafka;

import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.SocketTimeoutException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.security.cert.CertificateException;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import javax.net.ssl.SSLHandshakeException;
import javax.security.auth.login.FailedLoginException;
import javax.security.auth.login.LoginException;
import javax.security.sasl.SaslException;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetOutOfRangeException;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.errors.IllegalSaslStateException;
import org.apache.kafka.common.errors.InvalidConfigurationException;
import org.apache.kafka.common.errors.SaslAuthenticationException;
import org.apache.kafka.common.errors.SslAuthenticationException;
import org.apache.kafka.common.errors.ThrottlingQuotaExceededException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.errors.UnsupportedSaslMechanismException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;
import software.amazon.awssdk.core.exception.SdkClientException;

import static org.apache.pinot.spi.ingestion.error.IngestionSourceErrorAssertions.assertAuth;
import static org.apache.pinot.spi.ingestion.error.IngestionSourceErrorAssertions.assertNotClassified;
import static org.apache.pinot.spi.ingestion.error.IngestionSourceErrorAssertions.assertSourceRead;
import static org.apache.pinot.spi.ingestion.error.IngestionSourceErrorVerdict.TARGET_BROKER;
import static org.apache.pinot.spi.ingestion.error.IngestionSourceErrorVerdict.TARGET_IDP;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;


public class KafkaSourceErrorClassificationTest {

  private static Throwable underPinot(Throwable failure) {
    return new RuntimeException("Pinot wrapper", failure);
  }

  @Test
  public void distinguishTypedBrokerRejectionFromAmbiguousSaslFailure() {
    assertNotClassified(underPinot(new SaslAuthenticationException(
        "Authentication failed during authentication due to invalid credentials with SASL mechanism PLAIN")));
    assertAuth(new UnsupportedSaslMechanismException("Client SASL mechanism 'PLAIN' not enabled in the server"),
        TARGET_BROKER);
    assertAuth(new IllegalSaslStateException("Unexpected handshake request"),
        TARGET_BROKER);
    assertNotClassified(underPinot(new SaslAuthenticationException("[uuid]: Access denied")));
  }

  @Test
  public void clientSideSaslRequiresAnIdentifiableCause() {
    Throwable credentialsGone = new SaslAuthenticationException(
        "An error: (java.security.PrivilegedActionException: javax.security.sasl.SaslException: Failed to find AWS "
            + "IAM Credentials [Caused by software.amazon.awssdk.core.exception.SdkClientException: Unable to load "
            + "credentials from any of the providers in the chain]) occurred when evaluating SASL token received from "
            + "the Kafka Broker.",
        new SaslException("Failed to find AWS IAM Credentials", SdkClientException.create(
            "Unable to load credentials from any of the providers in the chain AwsCredentialsProviderChain")));
    assertNotClassified(underPinot(credentialsGone));
    Throwable kerberosClient = new SaslAuthenticationException("An error occurred when evaluating SASL token",
        new SaslException("GSS initiate failed", new IllegalStateException("no valid credentials")));
    assertNotClassified(underPinot(kerberosClient));
    Throwable kdcTimeout = new SaslAuthenticationException("An error occurred when evaluating SASL token",
        new SaslException("GSS initiate failed", new SocketTimeoutException("Receive timed out")));
    assertSourceRead(underPinot(kdcTimeout), TARGET_IDP);
  }

  @Test
  public void malformedJaasCredentialsInTheRealClient() {
    Properties props = consumerProperties();
    props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
    props.put("security.protocol", "SASL_PLAINTEXT");
    props.put("sasl.mechanism", "PLAIN");
    props.put("sasl.jaas.config", "org.apache.kafka.common.security.plain.PlainLoginModule");
    assertAuth(constructConsumer(props), null);
    assertAuth(new KafkaException(new IllegalArgumentException(
        "Could not find a 'KafkaClient' entry in the JAAS configuration. System property "
            + "'java.security.auth.login.config' is not set")), null);
    assertNotClassified(new KafkaException(new IllegalArgumentException("Invalid poll timeout")));
  }

  @Test
  public void onlyTypedQuotaIsConclusive() {
    assertNotClassified(new SaslAuthenticationException("[uuid]: Too many connects"));
    assertSourceRead(new ThrottlingQuotaExceededException(0, "quota exceeded"), null);
  }

  @Test
  public void loginTextAloneDoesNotEstablishTheCause() {
    assertNotClassified(new LoginException("Unable to obtain token: "
        + new SSLHandshakeException("Received fatal alert: certificate_required")));
    assertNotClassified(new LoginException("An internal error occurred while retrieving token"));
    assertNotClassified(new LoginException("The unexpected response code 422 and error message "
        + "{\"invalid_grant\" - } was encountered reading the token endpoint response"));
    assertNotClassified(new LoginException("The response code 401 is in a user-supplied description"));
  }

  @Test
  public void topicAclDenied() {
    assertAuth(underPinot(new TopicAuthorizationException(Set.of("events"))),
        TARGET_BROKER);
  }

  @Test
  public void tlsFailureDependsOnWhichSideRejectedTheCertificate() {
    assertNotClassified(new SslAuthenticationException("SSL handshake failed"));
    Throwable weRejectedTheBroker = new SslAuthenticationException("SSL handshake failed",
        new SSLHandshakeException("PKIX path building failed",
            new CertificateException("unable to find valid certification path to requested target")));
    assertSourceRead(underPinot(weRejectedTheBroker), TARGET_BROKER);

    Throwable brokerRejectedUs = new SslAuthenticationException("SSL handshake failed",
        new SSLHandshakeException("Received fatal alert: bad_certificate"));
    assertAuth(underPinot(brokerRejectedUs), TARGET_BROKER);

    Throwable otherHandshakeFailure = new SslAuthenticationException("SSL handshake failed",
        new SSLHandshakeException("Received fatal alert: handshake_failure"));
    assertNotClassified(otherHandshakeFailure);
    assertNotClassified(new SslAuthenticationException("SSL handshake failed",
        new SSLHandshakeException("(certificate_required) Received fatal alert: certificate_required")));
  }

  @Test
  public void brokerNeverAnswered() {
    assertSourceRead(underPinot(new TimeoutException("Timeout expired while fetching topic metadata")), TARGET_BROKER);
  }

  @Test
  public void unresolvableBootstrapFromTheRealClient() {
    Properties props = consumerProperties();
    props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "no-such-broker.invalid:9092");
    assertSourceRead(underPinot(constructConsumer(props)), null);
  }

  @Test
  public void clientConfigErrorIsSourceRead() {
    assertSourceRead(new KafkaException("Failed to construct kafka consumer",
        new ConfigException("Invalid value FOO for configuration security.protocol")), null);
    assertNotClassified(new InvalidConfigurationException("Invalid configuration"));
  }

  @Test
  public void expiredOffsetWithoutResetPolicyIsSourceRead() {
    assertSourceRead(underPinot(new OffsetOutOfRangeException("Fetch position out of range",
        Map.of(new TopicPartition("events", 0), 42L))), TARGET_BROKER);
  }

  @Test
  public void oauthTokenEndpointRefusesTheClientInTheRealClient()
      throws Exception {
    assertThat(assertAuth(underPinot(constructOAuthConsumer(401, "{\"error\":\"invalid_client\"}")),
        TARGET_IDP).getCode()).isEqualTo("invalid_client");
    assertThat(assertAuth(underPinot(constructOAuthConsumer(400, "{\"error\":\"invalid_grant\"}")),
        TARGET_IDP).getCode()).isEqualTo("invalid_grant");
    assertThat(assertAuth(underPinot(constructOAuthConsumer(400, "{\"error\":\"unauthorized_client\"}")),
        TARGET_IDP).getCode()).isEqualTo("unauthorized_client");
    assertThat(assertAuth(underPinot(constructOAuthConsumer(403, "{}")), TARGET_IDP).getCode()).isEqualTo("403");
    assertThat(assertAuth(underPinot(constructOAuthConsumer(400, "{\"error\":\"invalid_request\"}")),
        TARGET_IDP).getCode()).isEqualTo("invalid_request");
    assertThat(assertAuth(underPinot(constructOAuthConsumer(401, "{\"error\":\"invalid_request\"}")),
        TARGET_IDP).getCode()).isEqualTo("invalid_request");
    assertNotClassified(underPinot(constructOAuthConsumer(400, "{\"error\":\"invalid_dpop_proof\"}")));
    assertAuth(underPinot(constructOAuthConsumer(401, "{\"error\":\"invalid_dpop_proof\"}")),
        TARGET_IDP);
  }

  @DataProvider
  public Object[][] retryableTokenErrors() {
    return new Object[][]{
        {"invalid_client"}, {"invalid_grant"}, {"server_error"}
    };
  }

  @Test(dataProvider = "retryableTokenErrors")
  public void namedErrorsAt422(String code)
      throws Exception {
    Throwable failure = underPinot(constructOAuthConsumer(422, "{\"error\":\"" + code + "\"}"));
    if (code.equals("server_error")) {
      assertThat(assertSourceRead(failure, TARGET_IDP).getCode()).isEqualTo(code);
    } else {
      assertThat(assertAuth(failure, TARGET_IDP).getCode()).isEqualTo(code);
    }
  }

  @Test
  public void tokenErrorIsIndependentOfItsDescription()
      throws Exception {
    String body = "{\"error\":\"server_error\",\"error_description\":\"try \\\"again\\\"\"}";
    assertThat(assertSourceRead(underPinot(constructOAuthConsumer(401, body)), TARGET_IDP).getCode())
        .isEqualTo("server_error");
  }

  @DataProvider
  public Object[][] nonTokenResponses() {
    return new Object[][]{
        {400, "{\"error\":\"vendor:denied\"}"},
        {400, "{\"error\":\"INVALID_CLIENT\"}"},
        {422, "{\"message\":{\"error\":\"invalid_grant\"}}"},
        {422, "{\"invalid_grant\" - }"},
        {422, "{\"error\":\"other\",\"error_description\":\"invalid_client\"}"},
        {405, "{\"status\":405,\"error\":\"Method Not Allowed\",\"path\":\"/oauth2/v1/keys\"}"},
        {406, "{\"error\":\"Not Acceptable\"}"},
        {409, "{\"error\":\"Conflict\"}"},
        {415, "{\"error\":\"Unsupported Media Type\"}"}
    };
  }

  @Test(dataProvider = "nonTokenResponses")
  public void oauthTokenUrlThatIsNotATokenEndpointDecidesByStatus(int status, String body)
      throws Exception {
    assertNotClassified(underPinot(constructOAuthConsumer(status, body)));
  }

  @Test
  public void oauthTokenEndpointThatFailedIsSourceReadInTheRealClient()
      throws Exception {
    assertSourceRead(underPinot(constructOAuthConsumer(404, "{\"error\":\"invalid_client\"}")), TARGET_IDP);
    assertSourceRead(underPinot(constructOAuthConsumer(408, "{\"error\":\"invalid_grant\"}")), TARGET_IDP);
    assertSourceRead(underPinot(constructOAuthConsumer(429, "{\"error\":\"invalid_grant\"}")), TARGET_IDP);
    assertSourceRead(underPinot(constructOAuthConsumer(503, "unavailable")), TARGET_IDP);
    assertSourceRead(underPinot(constructOAuthConsumer(503, "{\"error\":\"backend_error\"}")), TARGET_IDP);
    assertSourceRead(underPinot(constructOAuthConsumer(503, "{\"error\":\"invalid_client\"}")), TARGET_IDP);
    assertThat(assertSourceRead(underPinot(constructOAuthConsumer(404,
        "{\"message\":\"no Route matched with those values\"}")), TARGET_IDP).getCode()).isEqualTo("404");
    assertSourceRead(underPinot(constructOAuthConsumer(404,
        "{\"status\":404,\"error\":\"Not Found\",\"path\":\"/oauth/tokn\"}")), TARGET_IDP);
  }

  @Test
  public void kafkaDiscardsTheTypedConnectionFailure()
      throws Exception {
    int closedPort;
    try (ServerSocket socket = new ServerSocket(0)) {
      closedPort = socket.getLocalPort();
    }
    assertNotClassified(underPinot(constructOAuthConsumer("http://localhost:" + closedPort + "/token")));
  }

  @Test
  public void loginFailureRequiresTypedEvidence() {
    assertAuth(new FailedLoginException("login failed"), null);
    assertNotClassified(new LoginException("Password has expired (23)"));
    assertNotClassified(new LoginException("Unrelated error (24)"));
    assertNotClassified(new LoginException("Cannot contact any KDC for realm 'EXAMPLE.COM'"));
    assertNotClassified(new LoginException("Receive timed out"));
    assertNotClassified(new LoginException("Unable to obtain password from user"));
  }

  @Test
  public void classifiesClassesFromAnotherClassLoader()
      throws Exception {
    URL kafkaClients = TopicAuthorizationException.class.getProtectionDomain().getCodeSource().getLocation();
    try (URLClassLoader isolated = new URLClassLoader(new URL[]{kafkaClients}, ClassLoader.getPlatformClassLoader())) {
      Class<?> isolatedClass = isolated.loadClass(TopicAuthorizationException.class.getName());
      assertThat(isolatedClass).isNotSameAs(TopicAuthorizationException.class);
      Throwable denied = (Throwable) isolatedClass.getConstructor(String.class).newInstance("denied");
      assertAuth(underPinot(denied), TARGET_BROKER);
    }
  }

  private static Properties consumerProperties() {
    Properties props = new Properties();
    props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
    props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
    return props;
  }

  private static Throwable constructConsumer(Properties props) {
    try (KafkaConsumer<byte[], byte[]> ignored = new KafkaConsumer<>(props)) {
      fail("Expected the consumer construction to fail");
      return null;
    } catch (KafkaException e) {
      return e;
    }
  }

  private static Throwable constructOAuthConsumer(int status, String body)
      throws Exception {
    HttpServer server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
    server.createContext("/token", exchange -> {
      byte[] response = body.getBytes(StandardCharsets.UTF_8);
      exchange.sendResponseHeaders(status, response.length);
      exchange.getResponseBody().write(response);
      exchange.close();
    });
    server.start();
    try {
      return constructOAuthConsumer("http://localhost:" + server.getAddress().getPort() + "/token");
    } finally {
      server.stop(0);
    }
  }

  private static Throwable constructOAuthConsumer(String tokenUrl) {
    String allowedUrls = System.getProperty("org.apache.kafka.sasl.oauthbearer.allowed.urls");
    System.setProperty("org.apache.kafka.sasl.oauthbearer.allowed.urls", tokenUrl);
    try {
      Properties props = consumerProperties();
      props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
      props.put("security.protocol", "SASL_PLAINTEXT");
      props.put("sasl.mechanism", "OAUTHBEARER");
      props.put("sasl.oauthbearer.token.endpoint.url", tokenUrl);
      props.put("sasl.login.callback.handler.class",
          "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginCallbackHandler");
      props.put("sasl.login.retry.backoff.ms", "1");
      props.put("sasl.login.retry.backoff.max.ms", "1");
      props.put("sasl.jaas.config", "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required "
          + "clientId=\"fixture-client\" clientSecret=\"fixture-only\";");
      return constructConsumer(props);
    } finally {
      if (allowedUrls != null) {
        System.setProperty("org.apache.kafka.sasl.oauthbearer.allowed.urls", allowedUrls);
      } else {
        System.clearProperty("org.apache.kafka.sasl.oauthbearer.allowed.urls");
      }
    }
  }
}
