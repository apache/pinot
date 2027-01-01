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
package org.apache.pinot.plugin.inputformat.confluent;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import java.io.InterruptedIOException;
import java.net.SocketException;
import java.net.UnknownHostException;
import java.nio.ByteBuffer;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;
import javax.annotation.Nullable;
import javax.net.ssl.SSLException;
import org.apache.kafka.common.errors.AuthenticationException;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.pinot.spi.stream.RetriableDecodeException;


/// Decides whether a message that a Confluent schema registry decoder failed to decode is decoded again later or
/// dropped.
///
/// The realtime consumer drops a message whose decode throws and moves past it. When the failure comes from the schema
/// registry rather than from the message, the same message decodes once the registry answers, so the decoder throws
/// [RetriableDecodeException] instead: the consumer keeps the offset, backs off and decodes the message again, within
/// the stream config's `decodeRetryMaxDurationMillis`.
///
/// - The registry is unavailable: it could not be reached, timed out, throttled the request, answered 408, 429, 500,
///   502, 503 or 504, or rejected the client's credentials (401, 403). Retried.
/// - The registry does not know the message's schema (404). Retried for `schema.registry.notFoundMaxWaitSeconds`
///   (default 600, 0 drops at once) from the first such answer, then dropped until a message with that schema decodes.
/// - Any other failure, e.g. a malformed message, is a failure of the message and is dropped.
public final class SchemaRegistryFailureHandler {
  public static final String NOT_FOUND_MAX_WAIT_SECONDS_KEY = "schema.registry.notFoundMaxWaitSeconds";
  public static final long DEFAULT_NOT_FOUND_MAX_WAIT_SECONDS = 600;

  private static final Set<Integer> UNAVAILABLE_HTTP_STATUSES = Set.of(401, 403, 408, 429, 500, 502, 503, 504);
  private static final int NOT_FOUND_HTTP_STATUS = 404;
  // Bounds the cause chain walk, in case of a cycle
  private static final int MAX_CAUSE_DEPTH = 16;
  // Start of the current run of "not found" answers, by registry and schema. Shared by every decoder in the JVM, so
  // that the decoder of the next consuming segment carries on with the run. Bounded, in case of many unknown schemas.
  private static final Cache<String, Long> NOT_FOUND_SINCE_MS =
      CacheBuilder.newBuilder().maximumSize(10_000).expireAfterAccess(1, TimeUnit.HOURS).build();

  @VisibleForTesting
  enum Failure {
    REGISTRY_UNAVAILABLE, SCHEMA_NOT_FOUND, OTHER
  }

  private final String _registryUrl;
  private final String _topicName;
  private final long _notFoundMaxWaitMs;
  private final LongSupplier _clock;

  public SchemaRegistryFailureHandler(String registryUrl, String topicName, Map<String, String> props) {
    this(registryUrl, topicName, props, System::currentTimeMillis);
  }

  @VisibleForTesting
  SchemaRegistryFailureHandler(String registryUrl, String topicName, Map<String, String> props, LongSupplier clock) {
    _registryUrl = registryUrl;
    _topicName = topicName;
    String notFoundMaxWaitSeconds = props.get(NOT_FOUND_MAX_WAIT_SECONDS_KEY);
    long notFoundMaxWaitMs = TimeUnit.SECONDS.toMillis(notFoundMaxWaitSeconds != null
        ? Long.parseLong(notFoundMaxWaitSeconds.trim()) : DEFAULT_NOT_FOUND_MAX_WAIT_SECONDS);
    Preconditions.checkArgument(notFoundMaxWaitMs >= 0, "'%s' must not be negative, got: %s",
        NOT_FOUND_MAX_WAIT_SECONDS_KEY, notFoundMaxWaitSeconds);
    _notFoundMaxWaitMs = notFoundMaxWaitMs;
    _clock = clock;
  }

  /// Returns the exception to throw for the failure `e` to decode `payload`: a [RetriableDecodeException] when the
  /// message can decode later, otherwise `e`.
  public RuntimeException onFailure(RuntimeException e, byte[] payload) {
    String schema = schemaOf(payload);
    switch (classify(e)) {
      case REGISTRY_UNAVAILABLE:
        endNotFoundRun(schema);
        return new RetriableDecodeException(
            String.format("Schema registry unavailable while fetching schema %s for a message in topic: %s", schema,
                _topicName), e);
      case SCHEMA_NOT_FOUND:
        if (schema == null || _notFoundMaxWaitMs == 0) {
          return e;
        }
        long nowMs = _clock.getAsLong();
        Long sinceMs = NOT_FOUND_SINCE_MS.asMap().putIfAbsent(notFoundKey(schema), nowMs);
        long notFoundMs = sinceMs != null ? nowMs - sinceMs : 0;
        if (notFoundMs < _notFoundMaxWaitMs) {
          return new RetriableDecodeException(
              String.format("Schema %s not found in the schema registry for %dms while decoding a message in topic: %s."
                  + " Retrying up to %s=%d", schema, notFoundMs, _topicName, NOT_FOUND_MAX_WAIT_SECONDS_KEY,
                  TimeUnit.MILLISECONDS.toSeconds(_notFoundMaxWaitMs)), e);
        }
        return e;
      default:
        return e;
    }
  }

  /// Ends the run of "not found" answers for the schema of `payload`, which has decoded.
  public void onDecoded(byte[] payload) {
    if (!NOT_FOUND_SINCE_MS.asMap().isEmpty()) {
      endNotFoundRun(schemaOf(payload));
    }
  }

  private void endNotFoundRun(@Nullable String schema) {
    if (schema != null) {
      NOT_FOUND_SINCE_MS.invalidate(notFoundKey(schema));
    }
  }

  private String notFoundKey(String schema) {
    return _registryUrl + ' ' + schema;
  }

  /// Returns the schema reference in the Confluent wire format header: magic byte 0 and a 4-byte schema id, or magic
  /// byte 1 and a 16-byte schema GUID. Returns `null` for any other payload.
  @VisibleForTesting
  @Nullable
  static String schemaOf(byte[] payload) {
    if (payload.length >= 5 && payload[0] == 0) {
      return "id " + ByteBuffer.wrap(payload, 1, 4).getInt();
    }
    if (payload.length >= 17 && payload[0] == 1) {
      ByteBuffer buffer = ByteBuffer.wrap(payload, 1, 16);
      return "guid " + new UUID(buffer.getLong(), buffer.getLong());
    }
    return null;
  }

  /// Classifies a decode failure by its cause chain, which the Confluent deserializer builds around the registry's
  /// answer or the network failure reaching it.
  @VisibleForTesting
  static Failure classify(Throwable e) {
    Throwable cause = e;
    for (int depth = 0; cause != null && depth < MAX_CAUSE_DEPTH; depth++) {
      if (cause instanceof RestClientException) {
        int status = ((RestClientException) cause).getStatus();
        if (status == NOT_FOUND_HTTP_STATUS) {
          return Failure.SCHEMA_NOT_FOUND;
        }
        return UNAVAILABLE_HTTP_STATUSES.contains(status) ? Failure.REGISTRY_UNAVAILABLE : Failure.OTHER;
      }
      // The deserializer maps 408, 429, 5xx and timeouts to Kafka's retriable exceptions, and 401 and 403 to these two
      if (cause instanceof RetriableException || cause instanceof AuthenticationException
          || cause instanceof AuthorizationException) {
        return Failure.REGISTRY_UNAVAILABLE;
      }
      // The registry could not be reached. Other IOExceptions, e.g. EOFException, come from a malformed message.
      if (cause instanceof SocketException || cause instanceof InterruptedIOException
          || cause instanceof UnknownHostException || cause instanceof SSLException) {
        return Failure.REGISTRY_UNAVAILABLE;
      }
      cause = cause.getCause();
    }
    return Failure.OTHER;
  }
}
