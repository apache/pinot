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

import io.grpc.netty.NettyChannelBuilder;
import java.util.Map;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.utils.CommonConstants.MultiStageQueryRunner;
import org.testng.annotations.Test;

import static org.assertj.core.api.Assertions.assertThat;


public class GrpcKeepAliveConfigTest {

  @Test
  public void testDisabledWhenTimeNotPositive() {
    assertThat(GrpcKeepAliveConfig.DISABLED.isEnabled()).isFalse();
    assertThat(new GrpcKeepAliveConfig(0, 30_000, false).isEnabled()).isFalse();
    assertThat(new GrpcKeepAliveConfig(-1, 30_000, false).isEnabled()).isFalse();
  }

  @Test
  public void testEnabledExposesSettings() {
    GrpcKeepAliveConfig config = new GrpcKeepAliveConfig(300_000, 30_000, true);
    assertThat(config.isEnabled()).isTrue();
    assertThat(config.timeMs()).isEqualTo(300_000);
    assertThat(config.timeoutMs()).isEqualTo(30_000);
    assertThat(config.withoutCalls()).isTrue();
  }

  /// A zero or negative timeout is only rejected when keep-alive is on: gRPC would throw on it, while
  /// [GrpcKeepAliveConfig#DISABLED] must stay constructible whatever the timeout is.
  @Test(expectedExceptions = IllegalArgumentException.class,
      expectedExceptionsMessageRegExp = ".*keepAliveTimeoutMs must be positive.*")
  public void testRejectsNonPositiveTimeoutWhenEnabled() {
    new GrpcKeepAliveConfig(300_000, 0, false);
  }

  @Test
  public void testDisabledAllowsAnyTimeout() {
    assertThat(new GrpcKeepAliveConfig(-1, 0, false).isEnabled()).isFalse();
  }

  /// The whole point of routing both call sites through `configure`: a disabled policy must not reach gRPC, which
  /// rejects a non-positive `keepAliveTime` with an `IllegalArgumentException`.
  @Test
  public void testConfigureIsNoOpWhenDisabled() {
    NettyChannelBuilder builder = NettyChannelBuilder.forAddress("localhost", 12345).usePlaintext();
    assertThat(GrpcKeepAliveConfig.DISABLED.configure(builder)).isSameAs(builder);
    builder.build().shutdownNow();
  }

  @Test
  public void testConfigureAppliesWhenEnabled() {
    NettyChannelBuilder builder = NettyChannelBuilder.forAddress("localhost", 12345).usePlaintext();
    assertThat(new GrpcKeepAliveConfig(30_000, 5_000, true).configure(builder)).isSameAs(builder);
    builder.build().shutdownNow();
  }

  /// Defaults must be the ones an operator reads in the docs, resolved in one place so both the Java
  /// mailbox and any other engine maintaining its own mailbox channels see the same values.
  @Test
  public void testForMailboxChannelsDefaults() {
    GrpcKeepAliveConfig config = GrpcKeepAliveConfig.forMailboxChannels(new PinotConfiguration(Map.of()));
    assertThat(config.isEnabled()).as("mailbox channels must ping by default").isTrue();
    assertThat(config.timeMs()).isEqualTo(MultiStageQueryRunner.DEFAULT_CHANNEL_KEEP_ALIVE_TIME_MS);
    assertThat(config.timeoutMs()).isEqualTo(MultiStageQueryRunner.DEFAULT_CHANNEL_KEEP_ALIVE_TIMEOUT_MS);
    // Off by default: pings without an active call are refused by a peer left at Netty's own default.
    assertThat(config.withoutCalls()).isFalse();
  }

  /// The default interval must not exceed what an un-upgraded peer permits, or an upgraded instance
  /// would have its mailbox channels torn down with `GOAWAY(ENHANCE_YOUR_CALM)` during a rolling
  /// upgrade.
  @Test
  public void testDefaultIntervalIsSafeAgainstNettyServerDefault() {
    assertThat(MultiStageQueryRunner.DEFAULT_CHANNEL_KEEP_ALIVE_TIME_MS)
        .as("client keep-alive time must be >= the permit enforced by peers")
        .isGreaterThanOrEqualTo(MultiStageQueryRunner.DEFAULT_OF_MAILBOX_SERVER_PERMIT_KEEP_ALIVE_TIME_MS);
  }

  @Test
  public void testForMailboxChannelsOverrides() {
    GrpcKeepAliveConfig config = GrpcKeepAliveConfig.forMailboxChannels(new PinotConfiguration(Map.of(
        MultiStageQueryRunner.KEY_OF_CHANNEL_KEEP_ALIVE_TIME_MS, 30_000,
        MultiStageQueryRunner.KEY_OF_CHANNEL_KEEP_ALIVE_TIMEOUT_MS, 5_000,
        MultiStageQueryRunner.KEY_OF_CHANNEL_KEEP_ALIVE_WITHOUT_CALLS, true)));
    assertThat(config.timeMs()).isEqualTo(30_000);
    assertThat(config.timeoutMs()).isEqualTo(5_000);
    assertThat(config.withoutCalls()).isTrue();
  }

  @Test
  public void testForMailboxChannelsCanTurnKeepAliveOff() {
    GrpcKeepAliveConfig config = GrpcKeepAliveConfig.forMailboxChannels(new PinotConfiguration(Map.of(
        MultiStageQueryRunner.KEY_OF_CHANNEL_KEEP_ALIVE_TIME_MS, -1)));
    assertThat(config.isEnabled()).isFalse();
  }
}
