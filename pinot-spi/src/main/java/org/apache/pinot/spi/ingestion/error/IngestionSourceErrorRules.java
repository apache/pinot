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
package org.apache.pinot.spi.ingestion.error;

import com.fasterxml.jackson.databind.DeserializationFeature;
import java.io.IOException;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.net.http.HttpTimeoutException;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.annotation.Nullable;
import javax.net.ssl.SSLException;
import javax.security.auth.login.FailedLoginException;
import javax.security.auth.login.LoginException;
import org.apache.pinot.spi.utils.JsonUtils;


final class IngestionSourceErrorRules {
  private IngestionSourceErrorRules() {
  }

  private static final String TARGET_ADMIN = IngestionSourceErrorVerdict.TARGET_ADMIN;
  private static final String TARGET_BROKER = IngestionSourceErrorVerdict.TARGET_BROKER;
  private static final String TARGET_IDP = IngestionSourceErrorVerdict.TARGET_IDP;
  private static final String TARGET_KMS = IngestionSourceErrorVerdict.TARGET_KMS;
  private static final String TARGET_SCHEMA_REGISTRY = IngestionSourceErrorVerdict.TARGET_SCHEMA_REGISTRY;
  private static final String TARGET_STS = IngestionSourceErrorVerdict.TARGET_STS;

  private static final Set<String> INTERRUPTS = Set.of("java.lang.InterruptedException",
      "java.io.InterruptedIOException", "java.nio.channels.ClosedByInterruptException",
      "java.util.concurrent.CancellationException");

  @Nullable
  static IngestionSourceErrorVerdict matchEvidence(IngestionSourceErrorEvidence evidence) {
    String code = evidence.getCode();
    if (IngestionSourceErrorEvidence.UNREACHABLE.equals(code)) {
      return sourceRead(code, evidence.getTarget());
    }
    if (IngestionSourceErrorEvidence.LOCAL_PRECHECK.equals(code)) {
      return auth(code, evidence.getTarget());
    }
    if (IngestionSourceErrorEvidence.UNKNOWN_TOPIC_OR_PARTITION.equals(code)) {
      return sourceRead(code, evidence.getTarget() != null ? evidence.getTarget() : TARGET_BROKER);
    }
    return null;
  }

  @Nullable
  static IngestionSourceErrorVerdict matchSource(Throwable node, List<Throwable> below,
      @Nullable IngestionSourceErrorEvidence evidence) {
    Class<?> clazz = node.getClass();
    if (INTERRUPTS.contains(clazz.getName())) {
      return none(clazz.getSimpleName());
    }
    if (hasClass(clazz, AWS_SERVICE_EXCEPTION)) {
      return awsService(node, evidence);
    }
    if (hasClass(clazz, AWS_CLIENT_EXCEPTION)) {
      return awsClient(node, below);
    }
    if (hasClass(clazz, CONFLUENT_REST_CLIENT_EXCEPTION)) {
      return schemaRegistry(node);
    }
    IngestionSourceErrorVerdict kafka = kafka(node, below);
    if (kafka != null) {
      return kafka;
    }
    if (node instanceof FailedLoginException) {
      return auth(clazz.getSimpleName(), null);
    }
    if (node instanceof LoginException) {
      return kafkaTokenResponse(messageOf(node));
    }
    if (hasClass(clazz, PULSAR_CLIENT_EXCEPTION) || hasClass(clazz, PULSAR_V5_CLIENT_EXCEPTION)) {
      return pulsar(node, below);
    }
    if (hasClass(clazz, PULSAR_ADMIN_EXCEPTION)) {
      return pulsarAdmin(node, below);
    }
    if (hasClass(clazz, GAX_API_EXCEPTION)) {
      Object statusCode = invoke(node, "getStatusCode");
      return grpc(statusCode != null ? invoke(statusCode, "getCode") : null, below);
    }
    if (hasClass(clazz, GRPC_STATUS_RUNTIME_EXCEPTION) || hasClass(clazz, GRPC_STATUS_EXCEPTION)) {
      Object status = invoke(node, "getStatus");
      return grpc(status != null ? invoke(status, "getCode") : null, below);
    }
    if (hasClass(clazz, GOOGLE_AUTH_EXCEPTION)) {
      return googleAuth(below);
    }
    return null;
  }

  @Nullable
  static IngestionSourceErrorVerdict matchGeneric(Throwable node) {
    IngestionSourceErrorVerdict refused = tlsAlert(node, null);
    if (refused != null) {
      return refused;
    }
    return isNetworkFailure(node) ? sourceRead(node.getClass().getSimpleName(), null) : null;
  }

  @Nullable
  private static IngestionSourceErrorVerdict tlsAlert(Throwable node, @Nullable String target) {
    if (!(node instanceof SSLException)) {
      return null;
    }
    Matcher alert = TLS_ALERT.matcher(messageOf(node));
    if (!alert.matches()) {
      return null;
    }
    String name = alert.group(1);
    return TLS_REFUSAL_ALERTS.contains(name) ? auth(name, target) : null;
  }

  @Nullable
  private static IngestionSourceErrorVerdict credentialFailure(List<Throwable> below) {
    for (Throwable cause : below) {
      IngestionSourceErrorVerdict refused = tlsAlert(cause, TARGET_IDP);
      if (refused != null) {
        return refused;
      }
      if (isNetworkFailure(cause) || hasAnyClass(cause.getClass(), APACHE_NO_HTTP_RESPONSE)) {
        return sourceRead(cause.getClass().getSimpleName(), TARGET_IDP);
      }
      if (hasClass(cause.getClass(), GOOGLE_HTTP_RESPONSE_EXCEPTION)) {
        return googleTokenResponse(cause);
      }
    }
    return null;
  }

  private static boolean isNetworkFailure(Throwable throwable) {
    return throwable instanceof UnknownHostException || throwable instanceof SocketException
        || throwable instanceof SocketTimeoutException || throwable instanceof HttpTimeoutException
        || throwable instanceof SSLException;
  }

  private static final String AWS_SERVICE_EXCEPTION = "software.amazon.awssdk.awscore.exception.AwsServiceException";
  private static final String AWS_CLIENT_EXCEPTION = "software.amazon.awssdk.core.exception.SdkClientException";
  private static final String AWS_STS_EXCEPTION = "software.amazon.awssdk.services.sts.model.StsException";
  private static final String AWS_ABORTED = "software.amazon.awssdk.core.exception.AbortedException";
  private static final String AWS_CORE_SERVICE_EXCEPTION = "software.amazon.awssdk.core.exception.SdkServiceException";
  private static final Set<String> APACHE_NO_HTTP_RESPONSE = Set.of("org.apache.http.NoHttpResponseException",
      "org.apache.hc.core5.http.NoHttpResponseException");
  private static final Set<String> AWS_CALL_TIMEOUTS = Set.of(
      "software.amazon.awssdk.core.exception.ApiCallTimeoutException",
      "software.amazon.awssdk.core.exception.ApiCallAttemptTimeoutException");
  private static final Set<String> AWS_AUTH_CODES = Set.of("InvalidAccessKeyId", "SignatureDoesNotMatch",
      "InvalidSignatureException", "ExpiredToken", "ExpiredTokenException", "InvalidToken", "TokenRefreshRequired",
      "InvalidClientTokenId", "IncompleteSignature", "MissingAuthenticationToken", "UnrecognizedClientException",
      "RequestTimeTooSkewed", "RequestExpired", "RequestInTheFuture", "InvalidIdentityToken", "IDPRejectedClaim",
      "RegionDisabledException", "AccessDenied", "AccessDeniedException", "AccountProblem", "NotSignedUp",
      "AllAccessDisabled", "InvalidPayer");
  private static final Set<String> AWS_KMS_AUTH_CODES = Set.of("KMSAccessDeniedException",
      "KMSOptInRequired", "KMSKeyNotAccessibleFault");
  private static final Set<String> AWS_SOURCE_READ_CODES = Set.of("NoSuchKey", "NoSuchBucket", "InvalidObjectState",
      "ObjectNotInActiveTierError", "PermanentRedirect", "AuthorizationHeaderMalformed",
      "IllegalLocationConstraintException", "SlowDown", "ServiceUnavailable", "ServiceUnavailableException",
      "InternalError", "InternalFailure", "Throttling", "ThrottlingException", "EntityNotFoundException",
      "InternalServiceException", "ResourceNotFoundException", "ResourceInUseException",
      "ProvisionedThroughputExceededException", "LimitExceededException", "ExpiredIteratorException",
      "ExpiredNextTokenException", "IDPCommunicationError", "RequestTimeout");
  private static final Set<String> AWS_KMS_SOURCE_READ_CODES = Set.of("KMS.DisabledException",
      "KMS.KMSInvalidStateException", "KMS.NotFoundException", "KMSDisabledException", "KMSInvalidStateException",
      "KMSNotFoundException", "KMSThrottlingException");
  private static final Set<String> AWS_INVALID_REQUEST_CODES = Set.of("ValidationError", "ValidationException",
      "MalformedPolicyDocument", "PackedPolicyTooLarge", "InvalidInputException", "InvalidArgumentException");

  @Nullable
  private static IngestionSourceErrorVerdict awsService(Throwable node,
      @Nullable IngestionSourceErrorEvidence evidence) {
    boolean sts = hasClass(node.getClass(), AWS_STS_EXCEPTION);
    Object details = invoke(node, "awsErrorDetails");
    Object code = details != null ? invoke(details, "errorCode") : null;
    Object status = invoke(node, "statusCode");
    return awsCode(sts, code != null ? code.toString() : null, status instanceof Integer ? (Integer) status : 0,
        evidence);
  }

  @Nullable
  private static IngestionSourceErrorVerdict awsCode(boolean sts, @Nullable String code, int status,
      @Nullable IngestionSourceErrorEvidence evidence) {
    String target = sts ? TARGET_STS : evidence != null ? evidence.getTarget() : null;
    if (code == null || code.isEmpty()) {
      if (status == 403) {
        return auth("403", target);
      }
      if (status == 404 || isUnavailable(status)) {
        return sourceRead(String.valueOf(status), target);
      }
      return null;
    }
    if (AWS_AUTH_CODES.contains(code)) {
      return auth(code, target);
    }
    if (AWS_KMS_AUTH_CODES.contains(code)) {
      return auth(code, TARGET_KMS);
    }
    if (AWS_KMS_SOURCE_READ_CODES.contains(code)) {
      return sourceRead(code, TARGET_KMS);
    }
    if (AWS_SOURCE_READ_CODES.contains(code) || isUnavailable(status)) {
      return sourceRead(code, target);
    }
    if (AWS_INVALID_REQUEST_CODES.contains(code)) {
      return sts ? auth(code, target) : sourceRead(code, target);
    }
    return status == 403 ? auth(code, target) : null;
  }

  @Nullable
  private static IngestionSourceErrorVerdict awsClient(Throwable node, List<Throwable> below) {
    Class<?> clazz = node.getClass();
    if (hasClass(clazz, AWS_ABORTED)) {
      return none(clazz.getSimpleName());
    }
    if (hasAnyClass(clazz, AWS_CALL_TIMEOUTS)) {
      return sourceRead(clazz.getSimpleName(), null);
    }
    for (Throwable cause : below) {
      if (hasClass(cause.getClass(), AWS_CORE_SERVICE_EXCEPTION)) {
        Object status = invoke(cause, "statusCode");
        if (status instanceof Integer) {
          return httpStatus((Integer) status, null);
        }
      }
      IngestionSourceErrorVerdict transport = matchGeneric(cause);
      if (transport != null) {
        return transport;
      }
      if (hasAnyClass(cause.getClass(), APACHE_NO_HTTP_RESPONSE)) {
        return sourceRead(cause.getClass().getSimpleName(), null);
      }
    }
    return null;
  }

  private static final String KAFKA_ERRORS = "org.apache.kafka.common.errors.";
  private static final String KAFKA_EXCEPTION = "org.apache.kafka.common.KafkaException";
  private static final Set<String> KAFKA_JAAS_FAILURES = Set.of(
      "Login module control flag not specified in JAAS config",
      "Could not find a 'KafkaClient' entry in the JAAS configuration. System property "
          + "'java.security.auth.login.config' is not set");
  private static final String KAFKA_AUTHENTICATION = KAFKA_ERRORS + "AuthenticationException";
  private static final String KAFKA_AUTHORIZATION = KAFKA_ERRORS + "AuthorizationException";
  private static final String KAFKA_SASL_AUTHENTICATION = KAFKA_ERRORS + "SaslAuthenticationException";
  private static final String KAFKA_SSL_AUTHENTICATION = KAFKA_ERRORS + "SslAuthenticationException";
  private static final String KAFKA_CONFIG_EXCEPTION = "org.apache.kafka.common.config.ConfigException";
  private static final Set<String> KAFKA_BROKER_SOURCE_READ = Set.of(KAFKA_ERRORS + "TimeoutException",
      KAFKA_ERRORS + "DisconnectException", KAFKA_ERRORS + "UnknownTopicOrPartitionException",
      KAFKA_ERRORS + "OffsetOutOfRangeException", "org.apache.kafka.clients.consumer.OffsetOutOfRangeException");
  private static final String KAFKA_THROTTLING_QUOTA = KAFKA_ERRORS + "ThrottlingQuotaExceededException";
  private static final String SASL_EXCEPTION = "javax.security.sasl.SaslException";
  private static final Set<String> CERTIFICATE_REJECTED = Set.of("java.security.cert.CertificateException",
      "java.security.cert.CertPathValidatorException", "sun.security.validator.ValidatorException");
  private static final Pattern TLS_ALERT = Pattern.compile("Received fatal alert: ([a-z_]+)");
  private static final Set<String> TLS_REFUSAL_ALERTS = Set.of("bad_certificate", "unsupported_certificate",
      "certificate_revoked", "certificate_expired", "certificate_unknown", "unknown_ca", "certificate_required",
      "access_denied");

  @Nullable
  private static IngestionSourceErrorVerdict kafka(Throwable node, List<Throwable> below) {
    Class<?> clazz = node.getClass();
    String code = clazz.getSimpleName();
    if (hasClass(clazz, KAFKA_AUTHORIZATION)) {
      return auth(code, TARGET_BROKER);
    }
    if (hasClass(clazz, KAFKA_AUTHENTICATION)) {
      return kafkaAuthentication(node, below);
    }
    if (hasClass(clazz, KAFKA_THROTTLING_QUOTA) || hasClass(clazz, KAFKA_CONFIG_EXCEPTION)) {
      return sourceRead(code, null);
    }
    if (hasAnyClass(clazz, KAFKA_BROKER_SOURCE_READ)) {
      return sourceRead(code, below.isEmpty() ? TARGET_BROKER : null);
    }
    if (!below.isEmpty() && below.get(0) instanceof IllegalArgumentException && hasClass(clazz, KAFKA_EXCEPTION)
        && KAFKA_JAAS_FAILURES.contains(messageOf(below.get(0)))) {
      return auth(code, null);
    }
    return null;
  }

  @Nullable
  private static IngestionSourceErrorVerdict kafkaAuthentication(Throwable node, List<Throwable> below) {
    Class<?> clazz = node.getClass();
    String code = clazz.getSimpleName();
    if (hasClass(clazz, KAFKA_SSL_AUTHENTICATION)) {
      return kafkaTls(code, below);
    }
    for (Throwable cause : below) {
      if (hasClass(cause.getClass(), SASL_EXCEPTION)) {
        return credentialFailure(below);
      }
    }
    return hasClass(clazz, KAFKA_SASL_AUTHENTICATION) ? null : auth(code, TARGET_BROKER);
  }

  @Nullable
  private static IngestionSourceErrorVerdict kafkaTls(String code, List<Throwable> below) {
    for (Throwable cause : below) {
      if (hasAnyClass(cause.getClass(), CERTIFICATE_REJECTED)) {
        return sourceRead(code, TARGET_BROKER);
      }
    }
    for (Throwable cause : below) {
      if (cause instanceof SSLException) {
        IngestionSourceErrorVerdict refused = tlsAlert(cause, TARGET_BROKER);
        return refused != null ? refused : sourceRead(code, TARGET_BROKER);
      }
    }
    return null;
  }

  private static final String CONFLUENT_REST_CLIENT_EXCEPTION =
      "io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException";

  @Nullable
  private static IngestionSourceErrorVerdict schemaRegistry(Throwable node) {
    Object statusValue = invoke(node, "getStatus");
    if (!(statusValue instanceof Integer)) {
      return null;
    }
    int status = (Integer) statusValue;
    IngestionSourceErrorVerdict verdict = httpStatus(status, TARGET_SCHEMA_REGISTRY);
    return status == 422 ? sourceRead("422", TARGET_SCHEMA_REGISTRY) : verdict;
  }

  private static final String KAFKA_LOGIN = "org\\.apache\\.kafka\\.common\\.KafkaException: ";
  private static final String TOKEN_RESPONSE = " was encountered reading the token endpoint response";
  private static final Pattern KAFKA_TOKEN_REJECTION = Pattern.compile(KAFKA_LOGIN
      + "org\\.apache\\.kafka\\.common\\.security\\.oauthbearer\\.internals\\.secured\\.UnretryableException: "
      + "java\\.io\\.IOException: The response code ([45][0-9]{2}) and error response (.*)"
      + TOKEN_RESPONSE + "; will not attempt further retries", Pattern.DOTALL);
  private static final Pattern KAFKA_TOKEN_FAILURE = Pattern.compile(KAFKA_LOGIN
      + "java\\.io\\.IOException: The unexpected response code ([45][0-9]{2}) and error message (.*)"
      + TOKEN_RESPONSE, Pattern.DOTALL);
  private static final Pattern KAFKA_TOKEN_ERROR = Pattern.compile("\\{\"([a-z_]+)\" - .*\\}", Pattern.DOTALL);
  private static final Set<String> OAUTH_REFUSED = Set.of("invalid_client", "invalid_grant",
      "unsupported_grant_type", "invalid_request", "unauthorized_client", "invalid_scope", "access_denied");
  private static final Set<String> OAUTH_UNAVAILABLE = Set.of("server_error", "temporarily_unavailable");

  @Nullable
  private static IngestionSourceErrorVerdict kafkaTokenResponse(String message) {
    String header = message.lines().findFirst().orElse("");
    Matcher response = KAFKA_TOKEN_REJECTION.matcher(header);
    if (!response.matches()) {
      response = KAFKA_TOKEN_FAILURE.matcher(header);
      if (!response.matches()) {
        return null;
      }
    }
    Matcher error = KAFKA_TOKEN_ERROR.matcher(response.group(2));
    return oauth(error.matches() ? error.group(1) : null, Integer.parseInt(response.group(1)), TARGET_IDP);
  }

  @Nullable
  private static IngestionSourceErrorVerdict oauth(@Nullable String error, int status, @Nullable String authTarget) {
    if (status == 404 || isUnavailable(status)) {
      return sourceRead(String.valueOf(status), TARGET_IDP);
    }
    if (error != null && OAUTH_UNAVAILABLE.contains(error)) {
      return sourceRead(error, TARGET_IDP);
    }
    if (error != null && OAUTH_REFUSED.contains(error)) {
      return auth(error, authTarget);
    }
    return httpStatus(status, authTarget);
  }

  @Nullable
  private static IngestionSourceErrorVerdict httpStatus(int status, @Nullable String target) {
    String code = String.valueOf(status);
    if (status == 401 || status == 403) {
      return auth(code, target);
    }
    if (status == 404 || isUnavailable(status)) {
      return sourceRead(code, target);
    }
    return null;
  }

  private static boolean isUnavailable(int status) {
    return status == 408 || status == 429 || (status >= 500 && status < 600);
  }

  private static final String PULSAR_CLIENT_EXCEPTION = "org.apache.pulsar.client.api.PulsarClientException";
  private static final String PULSAR_V5_CLIENT_EXCEPTION = "org.apache.pulsar.client.api.v5.PulsarClientException";
  private static final String PULSAR_ADMIN_EXCEPTION = "org.apache.pulsar.client.admin.PulsarAdminException";
  private static final Set<String> PULSAR_SOURCE_READ = Set.of("TopicDoesNotExistException", "NotFoundException",
      "SubscriptionNotFoundException", "LookupException", "ConnectException", "TimeoutException",
      "BrokerMetadataException", "BrokerPersistenceException", "TopicTerminatedException", "NotAllowedException",
      "ConsumerBusyException", "NotConnectedException");
  private static final Set<String> PULSAR_CLIENT_SOURCE_READ = Set.of("InvalidServiceURL",
      "InvalidServiceURLException", "InvalidConfigurationException", "InvalidTopicNameException",
      "NotSupportedException", "CryptoException", "ChecksumException");

  @Nullable
  private static IngestionSourceErrorVerdict pulsar(Throwable node, List<Throwable> below) {
    for (Class<?> current = node.getClass(); current != null; current = current.getSuperclass()) {
      String name = current.getName();
      if (name.equals(PULSAR_CLIENT_EXCEPTION) || name.equals(PULSAR_V5_CLIENT_EXCEPTION)) {
        return null;
      }
      String simple = current.getSimpleName();
      if (!name.equals(PULSAR_CLIENT_EXCEPTION + "$" + simple)
          && !name.equals(PULSAR_V5_CLIENT_EXCEPTION + "$" + simple)) {
        continue;
      }
      if (simple.equals("AuthorizationException")) {
        return auth(simple, TARGET_BROKER);
      }
      if (simple.equals("TooManyRequestsException")) {
        return sourceRead(simple, null);
      }
      if (PULSAR_SOURCE_READ.contains(simple)) {
        return sourceRead(simple, TARGET_BROKER);
      }
      if (PULSAR_CLIENT_SOURCE_READ.contains(simple)) {
        return sourceRead(simple, null);
      }
      if (simple.equals("UnsupportedAuthenticationException")) {
        return auth(simple, null);
      }
      if (simple.equals("GettingAuthenticationDataException")) {
        return credentialFailure(below);
      }
      if (simple.equals("AlreadyClosedException")) {
        return none(simple);
      }
    }
    return null;
  }

  @Nullable
  private static IngestionSourceErrorVerdict pulsarAdmin(Throwable node, List<Throwable> below) {
    String simple = node.getClass().getSimpleName();
    if (simple.equals("ConnectException") || simple.equals("TimeoutException")) {
      return sourceRead(simple, TARGET_ADMIN);
    }
    if (simple.equals("UnsupportedAuthenticationException")) {
      return auth(simple, null);
    }
    if (simple.equals("GettingAuthenticationDataException")) {
      return credentialFailure(below);
    }
    if (node.getClass().getName().equals(PULSAR_ADMIN_EXCEPTION) && invoke(node, "getHttpError") == null) {
      return null;
    }
    Object status = invoke(node, "getStatusCode");
    return status instanceof Integer ? httpStatus((Integer) status, TARGET_ADMIN) : null;
  }

  private static final String GAX_API_EXCEPTION = "com.google.api.gax.rpc.ApiException";
  private static final String GRPC_STATUS_RUNTIME_EXCEPTION = "io.grpc.StatusRuntimeException";
  private static final String GRPC_STATUS_EXCEPTION = "io.grpc.StatusException";
  private static final String GOOGLE_AUTH_EXCEPTION = "com.google.auth.oauth2.GoogleAuthException";
  private static final String GOOGLE_HTTP_RESPONSE_EXCEPTION = "com.google.api.client.http.HttpResponseException";
  private static final Set<String> GRPC_SOURCE_READ = Set.of("FAILED_PRECONDITION", "RESOURCE_EXHAUSTED",
      "DEADLINE_EXCEEDED", "INTERNAL", "INVALID_ARGUMENT", "ALREADY_EXISTS");

  @Nullable
  private static IngestionSourceErrorVerdict grpc(@Nullable Object codeValue, List<Throwable> below) {
    if (!(codeValue instanceof Enum)) {
      return null;
    }
    String code = ((Enum<?>) codeValue).name();
    switch (code) {
      case "UNAUTHENTICATED":
        return below.isEmpty() ? auth(code, null) : credentialFailure(below);
      case "PERMISSION_DENIED":
        return auth(code, null);
      case "CANCELLED":
        return none(code);
      default:
        return GRPC_SOURCE_READ.contains(code) ? sourceRead(code, null) : null;
    }
  }

  @Nullable
  private static IngestionSourceErrorVerdict googleAuth(List<Throwable> below) {
    for (Throwable cause : below) {
      if (hasClass(cause.getClass(), GOOGLE_HTTP_RESPONSE_EXCEPTION)) {
        return googleTokenResponse(cause);
      }
    }
    return null;
  }

  @Nullable
  private static IngestionSourceErrorVerdict googleTokenResponse(Throwable response) {
    Object status = invoke(response, "getStatusCode");
    if (!(status instanceof Integer)) {
      return null;
    }
    int httpStatus = (Integer) status;
    if (httpStatus < 400 || httpStatus >= 600) {
      return null;
    }
    if (httpStatus == 404 || isUnavailable(httpStatus)) {
      return sourceRead(String.valueOf(httpStatus), TARGET_IDP);
    }
    Object content = invoke(response, "getContent");
    String error = null;
    if (content instanceof String) {
      try {
        error = JsonUtils.DEFAULT_READER.with(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
            .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree((String) content).path("error").textValue();
      } catch (IOException e) {
        return httpStatus(httpStatus, null);
      }
    }
    return oauth(error, httpStatus, null);
  }

  private static IngestionSourceErrorVerdict auth(@Nullable String code, @Nullable String target) {
    return IngestionSourceErrorVerdict.auth(code, target);
  }

  private static IngestionSourceErrorVerdict sourceRead(@Nullable String code, @Nullable String target) {
    return IngestionSourceErrorVerdict.sourceRead(code, target);
  }

  private static IngestionSourceErrorVerdict none(@Nullable String code) {
    return IngestionSourceErrorVerdict.none(code);
  }

  private static boolean hasClass(Class<?> clazz, String className) {
    return classNames(clazz).contains(className);
  }

  private static boolean hasAnyClass(Class<?> clazz, Set<String> classNames) {
    return !Collections.disjoint(classNames(clazz), classNames);
  }

  private static final ClassValue<Set<String>> CLASS_NAMES = new ClassValue<>() {
    @Override
    protected Set<String> computeValue(Class<?> type) {
      Set<String> names = new HashSet<>();
      collectNames(type, names);
      return Set.copyOf(names);
    }
  };

  private static void collectNames(@Nullable Class<?> clazz, Set<String> names) {
    for (Class<?> current = clazz; current != null; current = current.getSuperclass()) {
      if (!names.add(current.getName())) {
        continue;
      }
      for (Class<?> iface : current.getInterfaces()) {
        collectNames(iface, names);
      }
    }
  }

  static Set<String> classNames(Class<?> clazz) {
    return CLASS_NAMES.get(clazz);
  }

  private static String messageOf(Throwable throwable) {
    return IngestionSourceErrorRule.messageOf(throwable);
  }

  @Nullable
  private static Object invoke(Object target, String methodName) {
    return IngestionSourceErrorRule.invoke(target, methodName);
  }
}
