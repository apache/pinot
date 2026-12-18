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

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.BindException;
import java.net.ConnectException;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.SSLHandshakeException;
import javax.security.auth.login.LoginException;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.apache.logging.log4j.core.layout.PatternLayout;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.Test;

import static org.assertj.core.api.Assertions.assertThat;


public class IngestionSourceErrorClassifierTest {
  private final List<IngestionSourceErrorRule> _registered = new ArrayList<>();

  private static class RefusedException extends RuntimeException {
    RefusedException(Throwable cause) {
      super("refused", cause);
    }
  }

  private static class MissingException extends RuntimeException {
    MissingException() {
      super("missing");
    }
  }

  private static class OurFailureException extends IOException {
    OurFailureException() {
      super("ours");
    }
  }

  private static final IngestionSourceErrorRule TEST_RULES = (node, below, evidence) -> {
    if (IngestionSourceErrorRule.hasClass(node.getClass(), RefusedException.class.getName())) {
      return IngestionSourceErrorVerdict.auth("refused", null);
    }
    if (IngestionSourceErrorRule.hasClass(node.getClass(), MissingException.class.getName())) {
      return IngestionSourceErrorVerdict.sourceRead("missing", null);
    }
    if (IngestionSourceErrorRule.hasClass(node.getClass(), OurFailureException.class.getName())) {
      return IngestionSourceErrorVerdict.none("ours");
    }
    return null;
  };

  private void register(IngestionSourceErrorRule rule) {
    IngestionSourceErrorClassifier.registerRule(rule);
    _registered.add(rule);
  }

  @AfterMethod
  public void unregister() {
    _registered.forEach(IngestionSourceErrorClassifier::unregisterRule);
    _registered.clear();
  }

  @SuppressWarnings("unchecked")
  private static <E extends Throwable> E sneaky(Throwable t)
      throws E {
    throw (E) t;
  }

  private static Optional<IngestionSourceErrorCategory> categoryOf(Throwable failure) {
    return IngestionSourceErrorClassifier.classify(failure).map(IngestionSourceErrorClassification::getCategory);
  }

  @Test
  public void networkFailureUnderWrappersIsSourceRead() {
    Throwable failure = new RuntimeException("Pinot wrapper", new IllegalStateException(new ConnectException("x")));
    IngestionSourceErrorClassification classification = IngestionSourceErrorClassifier.classify(failure).get();
    assertThat(classification.getCategory()).isEqualTo(IngestionSourceErrorCategory.SOURCE_READ);
    assertThat(classification.getExceptionClass()).isEqualTo(ConnectException.class.getName());
  }

  @Test
  public void peerRejectingOurCertificateIsAuthOverAnyTransport() {
    IngestionSourceErrorClassification rejected = IngestionSourceErrorClassifier.classify(new RuntimeException(
        "Error retrieving Avro schema", new SSLHandshakeException("Received fatal alert: bad_certificate"))).get();
    assertThat(rejected.getCategory()).isEqualTo(IngestionSourceErrorCategory.AUTH);
    assertThat(categoryOf(new RuntimeException(new SSLHandshakeException("Received fatal alert: access_denied"))))
        .contains(IngestionSourceErrorCategory.AUTH);
  }

  @Test
  public void unrecognizedHandshakeIsInconclusive() {
    assertThat(categoryOf(new RuntimeException(new SSLHandshakeException("Received fatal alert: handshake_failure"))))
        .isEmpty();
    SSLHandshakeException prefixed =
        new SSLHandshakeException("(certificate_required) Received fatal alert: certificate_required");
    assertThat(categoryOf(prefixed)).isEmpty();
  }

  @Test
  public void embeddedAlertIsNotAPeerRejection() {
    assertThat(categoryOf(new SSLHandshakeException("nested: Received fatal alert: bad_certificate"))).isEmpty();
  }

  @Test
  public void anyNetworkFailureIsSourceReadWhoeverOwnsTheEndpoint() {
    assertThat(categoryOf(new RuntimeException(
        new ConnectException("Connect to 169.254.169.254:80 [/169.254.169.254] failed: Connection refused"))))
        .contains(IngestionSourceErrorCategory.SOURCE_READ);
    assertThat(categoryOf(new RuntimeException(new BindException("Cannot assign requested address"))))
        .contains(IngestionSourceErrorCategory.SOURCE_READ);
    assertThat(categoryOf(new RuntimeException(new SocketException("Too many open files"))))
        .contains(IngestionSourceErrorCategory.SOURCE_READ);
    assertThat(categoryOf(new RuntimeException(new SocketException("Connection reset"))))
        .contains(IngestionSourceErrorCategory.SOURCE_READ);
  }

  @Test
  public void socketTimeoutIsSourceReadThoughItExtendsInterruptedIOException() {
    assertThat(categoryOf(new RuntimeException(new SocketTimeoutException("Read timed out"))))
        .contains(IngestionSourceErrorCategory.SOURCE_READ);
    assertThat(categoryOf(new RuntimeException(new InterruptedIOException()))).isEmpty();
  }

  @Test
  public void unrelatedFailureIsNotClassified() {
    assertThat(categoryOf(new IllegalArgumentException("bad config"))).isEmpty();
    assertThat(categoryOf(new RuntimeException(new InterruptedException()))).isEmpty();
  }

  @Test
  public void exclusionBeneathADecidingSourceExceptionWins() {
    register(TEST_RULES);
    assertThat(categoryOf(new RefusedException(new OurFailureException()))).isEmpty();
    assertThat(categoryOf(new RuntimeException(new OurFailureException().initCause(new RefusedException(null)))))
        .contains(IngestionSourceErrorCategory.AUTH);
  }

  @Test
  public void sourceRuleBeatsGenericNetworkRule() {
    register(TEST_RULES);
    assertThat(categoryOf(new RefusedException(new ConnectException("x")))).contains(IngestionSourceErrorCategory.AUTH);
  }

  @Test
  public void refusalHiddenInSuppressedFailuresWins() {
    register(TEST_RULES);
    Throwable failure = new MissingException();
    failure.addSuppressed(new RuntimeException("cleanup failed", new RefusedException(null)));
    assertThat(categoryOf(failure)).contains(IngestionSourceErrorCategory.AUTH);
  }

  @Test
  public void causeSharedByTwoBranchesIsReadUnderEachBranchsEvidence() {
    register((node, below, evidence) -> !(node instanceof RefusedException) ? null
        : evidence != null && "cancelled".equals(evidence.getCode())
            ? IngestionSourceErrorVerdict.none("cancelled")
            : IngestionSourceErrorVerdict.auth("refused", null));
    Throwable shared = new RefusedException(null);
    Throwable cancelled = IngestionSourceErrorEvidence.attach(new RuntimeException("first attempt", shared),
        new IngestionSourceErrorEvidence().setEvidence(0, "cancelled"));
    Throwable refused = IngestionSourceErrorEvidence.attach(new RuntimeException("second attempt", shared),
        new IngestionSourceErrorEvidence().setTarget(IngestionSourceErrorVerdict.TARGET_BROKER));
    for (List<Throwable> branches : List.of(List.of(cancelled, refused), List.of(refused, cancelled))) {
      Throwable failure = new RuntimeException("all attempts failed");
      branches.forEach(failure::addSuppressed);
      assertThat(categoryOf(failure)).contains(IngestionSourceErrorCategory.AUTH);
    }
  }

  @Test
  public void genericRuleAppliesOnlyWhereNoSourceRuleDecidedTheChain() {
    IngestionSourceErrorRule remoteFileMissing = (node, below, evidence) -> node instanceof FileNotFoundException
        ? IngestionSourceErrorVerdict.sourceRead("FileNotFoundException", null) : null;
    IngestionSourceErrorClassifier.registerGenericRule(remoteFileMissing);
    try {
      register(TEST_RULES);
      assertThat(categoryOf(new RuntimeException(new FileNotFoundException("s3://bucket/input"))))
          .contains(IngestionSourceErrorCategory.SOURCE_READ);
      assertThat(categoryOf(new RefusedException(new FileNotFoundException("s3://bucket/input"))))
          .contains(IngestionSourceErrorCategory.AUTH);
      assertThat(categoryOf(new OurFailureException().initCause(new FileNotFoundException("s3://bucket/input"))))
          .isEmpty();
    } finally {
      IngestionSourceErrorClassifier.unregisterGenericRule(remoteFileMissing);
    }
  }

  @Test
  public void registeredGenericRulesKeepTheContractOfTheOthers() {
    IngestionSourceErrorRule missingIsRead = (node, below, evidence) -> node instanceof FileNotFoundException
        ? IngestionSourceErrorVerdict.sourceRead("FileNotFoundException", null) : null;
    IngestionSourceErrorRule missingIsAuth = (node, below, evidence) -> node instanceof FileNotFoundException
        ? IngestionSourceErrorVerdict.auth("FileNotFoundException", null)
        : null;
    IngestionSourceErrorRule connectIsAuth = (node, below, evidence) -> node instanceof ConnectException
        ? IngestionSourceErrorVerdict.auth("ConnectException", null) : null;
    IngestionSourceErrorRule failing = (node, below, evidence) -> {
      throw new IllegalStateException("rule bug");
    };
    List<IngestionSourceErrorRule> rules = List.of(failing, missingIsRead, missingIsAuth, connectIsAuth);
    rules.forEach(IngestionSourceErrorClassifier::registerGenericRule);
    try {
      assertThat(categoryOf(new RuntimeException(new FileNotFoundException("s3://bucket/input"))))
          .contains(IngestionSourceErrorCategory.AUTH);
      assertThat(categoryOf(new RuntimeException(new ConnectException("refused"))))
          .contains(IngestionSourceErrorCategory.SOURCE_READ);
      Throwable failure = new RuntimeException("task failed");
      failure.addSuppressed(sourceCall(new RuntimeException("source read failed", new IllegalStateException())));
      failure.addSuppressed(new RuntimeException("deep store read failed", new FileNotFoundException("/segments/a")));
      assertThat(categoryOf(failure)).isEmpty();
    } finally {
      rules.forEach(IngestionSourceErrorClassifier::unregisterGenericRule);
    }
  }

  @Test(timeOut = 10_000)
  public void registrationDuringClassificationIsVisibleToLaterCalls()
      throws Exception {
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch resume = new CountDownLatch(1);
    register((node, below, evidence) -> {
      entered.countDown();
      try {
        resume.await();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
      return null;
    });
    register(TEST_RULES);
    FutureTask<Optional<IngestionSourceErrorCategory>> first =
        new FutureTask<>(() -> categoryOf(new MissingException()));
    Thread worker = new Thread(first);
    worker.start();
    try {
      assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
      register((node, below, evidence) -> node instanceof MissingException
          ? IngestionSourceErrorVerdict.auth("denied", null) : null);
    } finally {
      resume.countDown();
      worker.join(5_000);
    }
    assertThat(first.get(5, TimeUnit.SECONDS)).isPresent();
    assertThat(categoryOf(new MissingException())).contains(IngestionSourceErrorCategory.AUTH);
    unregister();
    assertThat(categoryOf(new MissingException())).isEmpty();
  }

  @Test
  public void registrationOrderNeverChangesTheOutcome() {
    IngestionSourceErrorRule readRule = (node, below, evidence) -> node instanceof MissingException
        ? IngestionSourceErrorVerdict.sourceRead("read", null) : null;
    IngestionSourceErrorRule authRule = (node, below, evidence) -> node instanceof MissingException
        ? IngestionSourceErrorVerdict.auth("auth", null) : null;
    IngestionSourceErrorRule noneRule = (node, below, evidence) -> node instanceof MissingException
        ? IngestionSourceErrorVerdict.none("none") : null;

    register(readRule);
    register(authRule);
    assertThat(categoryOf(new MissingException())).contains(IngestionSourceErrorCategory.AUTH);
    unregister();
    register(authRule);
    register(readRule);
    assertThat(categoryOf(new MissingException())).contains(IngestionSourceErrorCategory.AUTH);

    register(noneRule);
    assertThat(categoryOf(new MissingException())).isEmpty();
  }

  @Test
  public void registrationOrderNeverChangesTheDetailEither() {
    IngestionSourceErrorRule ruleB = (node, below, evidence) -> node instanceof MissingException
        ? IngestionSourceErrorVerdict.auth("b", "idp") : null;
    IngestionSourceErrorRule ruleA = (node, below, evidence) -> node instanceof MissingException
        ? IngestionSourceErrorVerdict.auth("a", "broker") : null;
    register(ruleB);
    register(ruleA);
    assertLowestCodeWins();
    unregister();
    register(ruleA);
    register(ruleB);
    assertLowestCodeWins();
  }

  private static void assertLowestCodeWins() {
    IngestionSourceErrorClassification classification =
        IngestionSourceErrorClassifier.classify(new MissingException()).orElseThrow();
    assertThat(classification.getCode()).isEqualTo("a");
    assertThat(classification.getTarget()).isEqualTo("broker");
  }

  @Test
  public void registeredRuleNeverOverridesABuiltInDecision() {
    register((node, below, evidence) -> IngestionSourceErrorVerdict.auth("any", null));
    assertThat(categoryOf(new RuntimeException("wrapper", new InterruptedException()))).isEmpty();
  }

  @Test
  public void failingRuleCountsAsNoDecision() {
    register((node, below, evidence) -> {
      throw new IllegalStateException("rule bug");
    });
    register((node, below, evidence) -> {
      throw new NoClassDefFoundError("sdk class missing");
    });
    register((node, below, evidence) -> {
      throw new Error("plain error");
    });
    register(TEST_RULES);
    assertThat(categoryOf(new MissingException())).contains(IngestionSourceErrorCategory.SOURCE_READ);
  }

  @Test
  public void classifyNeverThrows() {
    Throwable hostileNetwork = new UnknownHostException() {
      @Override
      public String getMessage() {
        throw new IllegalStateException("getMessage fails");
      }
    };
    assertThat(categoryOf(new RuntimeException("wrapper", hostileNetwork)))
        .contains(IngestionSourceErrorCategory.SOURCE_READ);
    Throwable hostileLogin = new LoginException() {
      @Override
      public String getMessage() {
        throw new IllegalStateException("getMessage fails");
      }
    };
    assertThat(categoryOf(new RuntimeException("wrapper", hostileLogin))).isEmpty();

    register((node, below, evidence) -> {
      throw IngestionSourceErrorClassifierTest.<RuntimeException>sneaky(new IOException("checked"));
    });
    register((node, below, evidence) -> {
      throw new StackOverflowError();
    });
    assertThat(categoryOf(new ConnectException("refused"))).contains(IngestionSourceErrorCategory.SOURCE_READ);
    Throwable hostileCause = new RuntimeException("wrapper") {
      @Override
      public synchronized Throwable getCause() {
        throw new IllegalStateException("getCause fails");
      }
    };
    assertThat(categoryOf(hostileCause)).isEmpty();

    RuntimeException a = new RuntimeException("a");
    RuntimeException b = new RuntimeException("b", a);
    a.initCause(b);
    a.addSuppressed(b);
    assertThat(categoryOf(a)).isEmpty();
  }

  @Test
  public void classificationFailuresWarnAtMostOnceAMinuteWithoutTheFailuresMessage() {
    String marker = "fixture-secret";
    IngestionSourceErrorRule brokenRule = (node, below, evidence) -> {
      IllegalStateException failure = new IllegalStateException("rule failed on: " + node.getMessage(), node);
      failure.addSuppressed(new RuntimeException(node.getMessage()));
      throw failure;
    };
    register(brokenRule);
    IngestionSourceErrorClassifier.LAST_FAILURE_LOG_MS.set(0);
    WarnCapture warnings = WarnCapture.attachTo(IngestionSourceErrorClassifier.class.getName());
    try {
      for (int i = 0; i < 1_000; i++) {
        assertThat(categoryOf(new ConnectException(marker))).contains(IngestionSourceErrorCategory.SOURCE_READ);
      }
      assertThat(warnings._rendered).hasSize(1);
      String ruleWarning = warnings._rendered.get(0);
      assertThat(ruleWarning).startsWith("Ingestion source error rule: " + brokenRule.getClass().getName() + " failed");
      assertThat(ruleWarning).contains(IllegalStateException.class.getName());
      assertThat(ruleWarning).doesNotContain(marker);

      IngestionSourceErrorClassifier.LAST_FAILURE_LOG_MS.set(System.currentTimeMillis() - 50_000);
      categoryOf(new ConnectException(marker));
      assertThat(warnings._rendered).hasSize(1);
      IngestionSourceErrorClassifier.LAST_FAILURE_LOG_MS.set(System.currentTimeMillis() - 70_000);
      categoryOf(new ConnectException(marker));
      assertThat(warnings._rendered).hasSize(2);

      IngestionSourceErrorClassifier.LAST_FAILURE_LOG_MS.set(0);
      Throwable hostileCause = new RuntimeException(marker) {
        @Override
        public synchronized Throwable getCause() {
          throw new IllegalStateException(marker);
        }
      };
      assertThat(categoryOf(hostileCause)).isEmpty();
      assertThat(warnings._rendered).hasSize(3);
      String walkWarning = warnings._rendered.get(2);
      assertThat(walkWarning).startsWith(
          "Failed to classify an ingestion source failure: " + hostileCause.getClass().getName());
      assertThat(walkWarning).doesNotContain(marker);
      IngestionSourceErrorClassifier.LAST_FAILURE_LOG_MS.set(0);
      assertThat(IngestionSourceErrorClassifier.classify(null)).isEmpty();
      assertThat(warnings._rendered).hasSize(4);
    } finally {
      warnings.detach();
    }
  }

  private static final class WarnCapture extends AbstractAppender {
    private static final PatternLayout RENDERING = PatternLayout.newBuilder().setPattern("%m%n%throwable").build();
    final List<String> _rendered = new CopyOnWriteArrayList<>();
    private final Logger _logger;

    private WarnCapture(Logger logger) {
      super("IngestionSourceErrorClassifierTestCapture", null, null, true, Property.EMPTY_ARRAY);
      _logger = logger;
    }

    static WarnCapture attachTo(String loggerName) {
      LoggerContext context = (LoggerContext) LogManager.getContext(false);
      WarnCapture capture = new WarnCapture(context.getLogger(loggerName));
      capture.start();
      capture._logger.addAppender(capture);
      return capture;
    }

    void detach() {
      _logger.removeAppender(this);
      stop();
      LoggerContext context = _logger.getContext();
      context.getConfiguration().removeLogger(_logger.getName());
      context.updateLoggers();
    }

    @Override
    public void append(LogEvent event) {
      if (event.getLevel() == Level.WARN) {
        _rendered.add(RENDERING.toSerializable(event));
      }
    }
  }

  @Test
  public void deeplyNestedSuppressedFailuresNeverOverflowTheStack()
      throws Exception {
    Throwable root = new RuntimeException("outermost");
    Throwable current = root;
    for (int i = 0; i < 5_000; i++) {
      Throwable nested = i == 998 ? new ConnectException("unreachable") : new RuntimeException("level " + i);
      current.addSuppressed(nested);
      current = nested;
    }
    current.addSuppressed(new SSLHandshakeException("Received fatal alert: bad_certificate"));
    AtomicReference<Object> result = new AtomicReference<>();
    Thread thread = new Thread(null, () -> {
      try {
        result.set(categoryOf(root));
      } catch (Throwable t) {
        result.set(t);
      }
    }, "classify", 256 * 1024);
    thread.start();
    thread.join();
    assertThat(result.get()).isEqualTo(Optional.of(IngestionSourceErrorCategory.SOURCE_READ));
  }

  @Test
  public void sanitizedCodeCannotEstablishAuthentication() {
    Throwable failure = IngestionSourceErrorEvidence.attach(new IOException(),
        new IngestionSourceErrorEvidence().setEvidence(0, "local+precheck"));
    assertThat(IngestionSourceErrorEvidence.of(failure).getCode()).isEqualTo("local_precheck");
    assertThat(categoryOf(failure)).isEmpty();
  }

  @Test
  public void sanitizedCodeCannotEstablishABrokerReadFailure() {
    Throwable failure = IngestionSourceErrorEvidence.attach(new IOException(),
        new IngestionSourceErrorEvidence().setEvidence(0, "UNKNOWN+TOPIC_OR_PARTITION"));
    assertThat(categoryOf(failure)).isEmpty();
  }

  @Test
  public void recordedEvidenceDecidesAndIsNeverAFailureOfItsOwn() {
    Throwable unreachable = IngestionSourceErrorEvidence.attach(new RuntimeException("connect failed"),
        new IngestionSourceErrorEvidence().setEvidence(0, IngestionSourceErrorEvidence.UNREACHABLE));
    assertThat(categoryOf(new RuntimeException("wrapper", unreachable)))
        .contains(IngestionSourceErrorCategory.SOURCE_READ);

    Throwable missingTopic = IngestionSourceErrorEvidence.attach(new RuntimeException("Topic does not exist"),
        new IngestionSourceErrorEvidence().setEvidence(0, IngestionSourceErrorEvidence.UNKNOWN_TOPIC_OR_PARTITION));
    IngestionSourceErrorClassification classification = IngestionSourceErrorClassifier.classify(missingTopic).get();
    assertThat(classification.getCategory()).isEqualTo(IngestionSourceErrorCategory.SOURCE_READ);
    assertThat(classification.getTarget()).isEqualTo(IngestionSourceErrorVerdict.TARGET_BROKER);

    Throwable badKey = IngestionSourceErrorEvidence.attach(new IOException("Invalid PKCS#8 data."),
        new IngestionSourceErrorEvidence().setEvidence(0, IngestionSourceErrorEvidence.LOCAL_PRECHECK));
    assertThat(categoryOf(badKey)).contains(IngestionSourceErrorCategory.AUTH);

    Throwable unknownCode = IngestionSourceErrorEvidence.attach(new IOException("trust store unreadable"),
        new IngestionSourceErrorEvidence().setEvidence(0, "some_plugin_code"));
    assertThat(categoryOf(new ConnectException().initCause(unknownCode)))
        .contains(IngestionSourceErrorCategory.SOURCE_READ);

    Throwable targetOnly = IngestionSourceErrorEvidence.attach(new IllegalStateException(),
        new IngestionSourceErrorEvidence().setTarget(IngestionSourceErrorVerdict.TARGET_BROKER));
    assertThat(categoryOf(targetOnly)).isEmpty();
  }

  @Test
  public void evidenceSurvivesAThrowableWithSuppressionDisabled() {
    Throwable unsuppressible = new RuntimeException("no suppression", null, false, false) {
    };
    IngestionSourceErrorEvidence evidence =
        new IngestionSourceErrorEvidence().setEvidence(0, IngestionSourceErrorEvidence.UNREACHABLE);
    assertThat(IngestionSourceErrorEvidence.attach(unsuppressible, evidence)).isSameAs(unsuppressible);
    assertThat(unsuppressible.getSuppressed().length).isEqualTo(0);
    assertThat(IngestionSourceErrorEvidence.of(unsuppressible).getCode())
        .isEqualTo(IngestionSourceErrorEvidence.UNREACHABLE);
    assertThat(categoryOf(unsuppressible)).contains(IngestionSourceErrorCategory.SOURCE_READ);
  }

  private static <T extends Throwable> T sourceCall(T failure) {
    return IngestionSourceErrorEvidence.attach(failure, new IngestionSourceErrorEvidence().setBoundary(true));
  }

  @Test
  public void boundaryPreservesEvidenceFromTheSourceClient() {
    IOException source = IngestionSourceErrorEvidence.attach(new IOException(),
        new IngestionSourceErrorEvidence().setEvidence(0, IngestionSourceErrorEvidence.UNREACHABLE)
            .setTarget(IngestionSourceErrorVerdict.TARGET_BROKER).setResource("https://broker.example.com"));
    Throwable task = new RuntimeException();
    task.addSuppressed(sourceCall(source));
    task.addSuppressed(new SSLHandshakeException("Received fatal alert: bad_certificate"));

    IngestionSourceErrorClassification result = IngestionSourceErrorClassifier.classify(task).orElseThrow();
    assertThat(result.getCategory()).isEqualTo(IngestionSourceErrorCategory.SOURCE_READ);
    assertThat(result.getException()).isSameAs(source);
    assertThat(result.getEvidence().getCode()).isEqualTo(IngestionSourceErrorEvidence.UNREACHABLE);
    assertThat(result.getEvidence().getTarget()).isEqualTo(IngestionSourceErrorVerdict.TARGET_BROKER);
    assertThat(result.getEvidence().getResource()).isEqualTo("https://broker.example.com");
  }

  @Test
  public void boundaryLimitsTheReadToTheSourcesBranches() {
    register(TEST_RULES);
    Throwable failure = new RuntimeException("task failed");
    failure.addSuppressed(sourceCall(new RuntimeException("source read failed", new MissingException())));
    failure.addSuppressed(new RuntimeException("deep store read failed", new RefusedException(null)));
    assertThat(categoryOf(failure)).contains(IngestionSourceErrorCategory.SOURCE_READ);

    Throwable sourceFailure = sourceCall(new RuntimeException("source call failed", new IllegalStateException()));
    sourceFailure.addSuppressed(new RuntimeException("close failed", new ConnectException("refused")));
    assertThat(categoryOf(sourceFailure)).isEmpty();
    Throwable unmarked = new RuntimeException("source call failed", new IllegalStateException());
    unmarked.addSuppressed(new RuntimeException("close failed", new ConnectException("refused")));
    assertThat(categoryOf(unmarked)).contains(IngestionSourceErrorCategory.SOURCE_READ);
  }

  @Test
  public void classificationNamesTheDecidingExceptionAndItsEvidence() {
    register(TEST_RULES);
    RefusedException refusal = new RefusedException(null);
    IngestionSourceErrorEvidence evidence =
        new IngestionSourceErrorEvidence().setResource("https://broker.example.com:9093");
    IngestionSourceErrorClassification classification = IngestionSourceErrorClassifier.classify(
        IngestionSourceErrorEvidence.attach(new RuntimeException("wrapper", refusal), evidence)).get();
    assertThat(classification.getException()).isSameAs(refusal);
    assertThat(classification.getEvidence().getResource()).isEqualTo("https://broker.example.com:9093");
  }

  @Test
  public void oversizedEndpointIsNotRetainedInEvidence() {
    String uri = "https://" + "a".repeat(100_000) + ".example.com:9092/topic";
    assertThat(new IngestionSourceErrorEvidence().setResource(uri).getResource()).isEqualTo("unknown");
  }

  @Test
  public void evidenceKeepsTheInnermostClientsRecord() {
    Throwable failure = new RuntimeException();
    IngestionSourceErrorEvidence.attach(failure,
        new IngestionSourceErrorEvidence().setTarget(IngestionSourceErrorVerdict.TARGET_BROKER));
    IngestionSourceErrorEvidence.attach(failure,
        new IngestionSourceErrorEvidence().setTarget(IngestionSourceErrorVerdict.TARGET_IDP));
    assertThat(IngestionSourceErrorEvidence.of(failure).getTarget())
        .isEqualTo(IngestionSourceErrorVerdict.TARGET_BROKER);
    assertThat(failure.getSuppressed().length).isEqualTo(1);
  }

  @Test
  public void evidenceDropsUserInfoAndQueryAndBoundsItsTokens() {
    IngestionSourceErrorEvidence evidence = new IngestionSourceErrorEvidence()
        .setResource("https://fixture-user:fixture-secret@registry.example.com:8081/subjects?token=fixture-token")
        .setEvidence(403, "denied\nforged log line" + "x".repeat(200))
        .setTarget("schema registry");
    assertThat(evidence.getResource()).isEqualTo("https://registry.example.com:8081");
    assertThat(evidence.getTarget()).isEqualTo("schema_registry");
    String code = evidence.getCode();
    assertThat(code).hasSizeLessThanOrEqualTo(64);
    assertThat(code).doesNotContain("\n");
    assertThat(new IngestionSourceErrorEvidence().setResource("broker-1:9092 SASL_SSL").getResource())
        .isEqualTo("unknown");
    assertThat(IngestionSourceErrorVerdict.token("a😀b\uD83D c")).isEqualTo("a_b__c");
    assertThat(IngestionSourceErrorVerdict.token("😀".repeat(100_000))).isEqualTo("_".repeat(64));

    Throwable failure = IngestionSourceErrorEvidence.attach(new RuntimeException(), evidence);
    String printed = IngestionSourceErrorEvidence.of(failure).getMessage();
    assertThat(printed).doesNotContain("fixture-secret", "fixture-token", "fixture-user");
    assertThat(IngestionSourceErrorEvidence.of(new RuntimeException())).isNull();
  }
}
