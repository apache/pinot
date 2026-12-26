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
package org.apache.pinot.core.data.manager;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.apache.commons.io.FileUtils;
import org.apache.helix.HelixDataAccessor;
import org.apache.helix.HelixManager;
import org.apache.helix.PropertyKey;
import org.apache.helix.model.InstanceConfig;
import org.apache.helix.model.LiveInstance;
import org.apache.pinot.common.helix.ExtraInstanceConfig;
import org.apache.pinot.common.utils.URIUtils;
import org.apache.pinot.common.utils.fetcher.PinotFSSegmentFetcher;
import org.apache.pinot.common.utils.fetcher.SegmentFetcherFactory;
import org.apache.pinot.spi.config.instance.InstanceDataManagerConfig;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.utils.CommonConstants.Helix;
import org.mockito.MockedStatic;
import org.testng.annotations.Test;

import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;


public class StoredSegmentSourcePolicyTest {
  private static final String TABLE = "metrics_OFFLINE";
  private static final String SEGMENT = "segment +%";

  @Test
  public void testManagedControllerAndExplicitProxy()
      throws Exception {
    HelixDataAccessor accessor = mock(HelixDataAccessor.class);
    PropertyKey.Builder keys = new PropertyKey.Builder("test");
    when(accessor.keyBuilder()).thenReturn(keys);
    InstanceConfig controller = new InstanceConfig("Controller_localhost_9000");
    controller.setHostName("localhost");
    controller.setPort("9000");
    controller.addTag(Helix.CONTROLLER_INSTANCE);
    ExtraInstanceConfig controllerEndpoints = new ExtraInstanceConfig(controller);
    controllerEndpoints.setTlsPort("9443");
    controllerEndpoints.setControllerVipUrl("https://vip.example.test:8443");
    List<PropertyKey> controllerKeys = List.of(keys.instanceConfig(controller.getInstanceName()));
    when(accessor.getChildNames(keys.instanceConfigs()))
        .thenReturn(List.of(controller.getInstanceName(), "Server_localhost_8098"));
    when(accessor.<InstanceConfig>getProperty(controllerKeys, true)).thenReturn(List.of(controller));
    when(accessor.<LiveInstance>getProperty(keys.controllerLeader())).thenReturn(new LiveInstance("localhost_9001"));
    StoredSegmentSourcePolicy policy = policy(null, List.of("https://proxy.example.test/segments"), () -> accessor);

    String httpRoute = URIUtils.constructDownloadUrl("http://localhost:9000", "metrics", SEGMENT);
    String httpsRoute = URIUtils.constructDownloadUrl("https://localhost:9443", "metrics", SEGMENT);
    String legacyRoute = URIUtils.constructDownloadUrl("http://localhost:9001", "metrics", SEGMENT);
    String vipRoute = URIUtils.constructDownloadUrl("https://vip.example.test:8443", "metrics", SEGMENT);
    String proxyRoute = URIUtils.constructDownloadUrl("https://proxy.example.test:443", "metrics", SEGMENT);

    for (String route : List.of(httpRoute, httpsRoute, legacyRoute, vipRoute, proxyRoute)) {
      assertEquals(policy.validate(route, TABLE, SEGMENT), URI.create(route));
    }
    assertThrows(IllegalArgumentException.class, () -> policy.validate(httpRoute, "other_OFFLINE", SEGMENT));
    assertThrows(IllegalArgumentException.class, () -> policy.validate(vipRoute, "other_OFFLINE", SEGMENT));
    String literalSemicolonSegment = "snapshot;daily";
    String literalSemicolonRoute =
        URIUtils.constructDownloadUrl("http://localhost:9000", "metrics", literalSemicolonSegment);
    assertEquals(policy.validate(literalSemicolonRoute, TABLE, literalSemicolonSegment),
        URI.create(literalSemicolonRoute));
    String tableMatrixParameter = URIUtils.constructDownloadUrl("http://localhost:9000", "metrics;view=daily", SEGMENT);
    assertThrows(IllegalArgumentException.class,
        () -> policy.validate(tableMatrixParameter, "metrics;view=daily_OFFLINE", SEGMENT));
    assertThrows(IllegalArgumentException.class,
        () -> policy.validate("https://proxy.example.test/archive/example.tar.gz", TABLE, SEGMENT));
  }

  @Test
  public void testControllerOriginsSharedOnlyByManager() {
    PropertyKey.Builder keys = new PropertyKey.Builder("test");
    HelixDataAccessor accessor = mock(HelixDataAccessor.class);
    when(accessor.keyBuilder()).thenReturn(keys);
    InstanceConfig controller = new InstanceConfig("Controller_localhost_9000");
    controller.setHostName("localhost");
    controller.setPort("9000");
    controller.addTag(Helix.CONTROLLER_INSTANCE);
    List<PropertyKey> controllerKeys = List.of(keys.instanceConfig(controller.getInstanceName()));
    when(accessor.getChildNames(keys.instanceConfigs()))
        .thenReturn(List.of(controller.getInstanceName(), "Server_localhost_8098"));
    when(accessor.<InstanceConfig>getProperty(controllerKeys, true)).thenReturn(List.of(controller));
    HelixManager manager = mock(HelixManager.class);
    when(manager.getHelixDataAccessor()).thenReturn(accessor);

    HelixDataAccessor otherAccessor = mock(HelixDataAccessor.class);
    when(otherAccessor.keyBuilder()).thenReturn(keys);
    String missingController = "Controller_missing_9001";
    List<PropertyKey> otherControllerKeys = List.of(keys.instanceConfig(missingController));
    when(otherAccessor.getChildNames(keys.instanceConfigs())).thenReturn(List.of(missingController));
    when(otherAccessor.<InstanceConfig>getProperty(otherControllerKeys, true))
        .thenReturn(Collections.singletonList(null));
    HelixManager otherManager = mock(HelixManager.class);
    when(otherManager.getHelixDataAccessor()).thenReturn(otherAccessor);

    InstanceDataManagerConfig config = mock(InstanceDataManagerConfig.class);
    StoredSegmentSourcePolicy firstPolicy = new StoredSegmentSourcePolicy(config, manager);
    StoredSegmentSourcePolicy secondPolicy = new StoredSegmentSourcePolicy(config, manager);
    StoredSegmentSourcePolicy otherPolicy = new StoredSegmentSourcePolicy(config, otherManager);
    String firstRoute = URIUtils.constructDownloadUrl("http://localhost:9000", "metrics", SEGMENT);
    String secondRoute = URIUtils.constructDownloadUrl("http://localhost:9000", "other", SEGMENT);

    assertEquals(firstPolicy.validate(firstRoute, TABLE, SEGMENT), URI.create(firstRoute));
    assertEquals(secondPolicy.validate(secondRoute, "other_OFFLINE", SEGMENT), URI.create(secondRoute));
    assertThrows(IllegalArgumentException.class, () -> otherPolicy.validate(firstRoute, TABLE, SEGMENT));
    verify(manager).getHelixDataAccessor();
    verify(accessor).getChildNames(keys.instanceConfigs());
    verify(accessor).getProperty(controllerKeys, true);
    verify(otherAccessor).getProperty(otherControllerKeys, true);

    // A new controller can publish a segment before the cached origins expire.
    InstanceConfig added = new InstanceConfig("Controller_second_9000");
    added.addTag(Helix.CONTROLLER_INSTANCE);
    new ExtraInstanceConfig(added).setControllerVipUrl("https://new-vip.example.test");
    List<PropertyKey> updatedKeys = List.of(controllerKeys.get(0), keys.instanceConfig(added.getInstanceName()));
    when(accessor.getChildNames(keys.instanceConfigs()))
        .thenReturn(List.of(controller.getInstanceName(), added.getInstanceName()));
    when(accessor.<InstanceConfig>getProperty(updatedKeys, true)).thenReturn(List.of(controller, added));
    String newRoute = URIUtils.constructDownloadUrl("https://new-vip.example.test:443", "metrics", SEGMENT);
    String unknownRoute = URIUtils.constructDownloadUrl("https://unknown.example.test", "metrics", SEGMENT);
    assertEquals(firstPolicy.validate(newRoute, TABLE, SEGMENT), URI.create(newRoute));
    assertEquals(secondPolicy.validate(newRoute, TABLE, SEGMENT), URI.create(newRoute));
    verify(accessor).getProperty(updatedKeys, true);

    // Alternating misses for two retired VIPs trigger one scan each across the shared manager.
    String retiredRoute = URIUtils.constructDownloadUrl("https://retired.example.test", "other", SEGMENT);
    for (int i = 0; i < 2; i++) {
      assertThrows(IllegalArgumentException.class, () -> firstPolicy.validate(unknownRoute, TABLE, SEGMENT));
      assertThrows(IllegalArgumentException.class, () -> secondPolicy.validate(retiredRoute, "other_OFFLINE", SEGMENT));
    }
    verify(accessor, times(4)).getChildNames(keys.instanceConfigs());

    // A third VIP forces discovery and the new positive snapshot takes precedence over a cached miss.
    new ExtraInstanceConfig(added).setControllerVipUrl("https://next-vip.example.test");
    new ExtraInstanceConfig(controller).setControllerVipUrl("https://unknown.example.test");
    String nextRoute = URIUtils.constructDownloadUrl("https://next-vip.example.test", "other", SEGMENT);
    assertEquals(secondPolicy.validate(nextRoute, "other_OFFLINE", SEGMENT), URI.create(nextRoute));
    assertEquals(firstPolicy.validate(unknownRoute, TABLE, SEGMENT), URI.create(unknownRoute));
    verify(accessor, times(5)).getChildNames(keys.instanceConfigs());
  }

  @Test
  public void testTransientLocalResolution()
      throws Exception {
    Path workspace = Files.createTempDirectory("segment-resolution");
    try (MockedStatic<SegmentFetcherFactory> factory = mockStatic(SegmentFetcherFactory.class, CALLS_REAL_METHODS)) {
      Path root = Files.createDirectory(workspace.resolve("staging"));
      StoredSegmentSourcePolicy policy = policy(null, List.of(localUri(root)), () -> null);
      PinotFSSegmentFetcher fetcher = new PinotFSSegmentFetcher();
      fetcher.init(new PinotConfiguration(
          Map.of("retry.count", 4, "retry.wait.ms", 110, "retry.delay.scale.factor", 1.0)));
      factory.when(() -> SegmentFetcherFactory.getSegmentFetcher("file")).thenReturn(fetcher);

      // The configured fourth attempt is beyond the old fixed 200 ms window.
      Path file = root.resolve("segment.tar.gz");
      Path source = mock(Path.class);
      when(source.startsWith(root)).thenReturn(true);
      NoSuchFileException missing = new NoSuchFileException(file.toString());
      when(source.toRealPath()).thenThrow(missing, missing, missing)
          .thenAnswer(invocation -> Files.createFile(file).toRealPath());
      long start = System.nanoTime();
      assertEquals(policy.validateLocal(source, "metrics"), URI.create(localUri(file.toRealPath())));
      assertTrue(System.nanoTime() - start >= TimeUnit.MILLISECONDS.toNanos(300));
      verify(source, times(4)).toRealPath();

      Path unavailable = mock(Path.class);
      when(unavailable.startsWith(root)).thenReturn(true);
      when(unavailable.toRealPath()).thenThrow(missing);
      assertThrows(IllegalArgumentException.class, () -> policy.validateLocal(unavailable, "metrics"));
      verify(unavailable, times(4)).toRealPath();

      Path redirected = mock(Path.class);
      when(redirected.startsWith(root)).thenReturn(true);
      Path sibling = Files.createFile(workspace.resolve("sibling.tar.gz"));
      when(redirected.toRealPath()).thenThrow(missing).thenReturn(sibling.toRealPath());
      assertThrows(IllegalArgumentException.class, () -> policy.validateLocal(redirected, "metrics"));
      verify(redirected, times(2)).toRealPath();

      Path outside = mock(Path.class);
      assertThrows(IllegalArgumentException.class, () -> policy.validateLocal(outside, "metrics"));
      verify(outside, never()).toRealPath();
    } finally {
      FileUtils.deleteDirectory(workspace.toFile());
    }
  }

  @Test
  public void testLocalTableStorageAndStaging()
      throws Exception {
    Path workspace = Files.createTempDirectory("stored-segment-policy");
    try {
      Path store = Files.createDirectory(workspace.resolve("store"));
      Path tableRoot = Files.createDirectory(store.resolve("metrics"));
      Path managed = Files.writeString(tableRoot.resolve("segment +%.tar.gz"), "managed");
      Path plusTableRoot = Files.createDirectory(store.resolve("metrics archive"));
      Path plusTableSegment = Files.writeString(plusTableRoot.resolve("segment.tar.gz"), "managed");
      Path staging = Files.createDirectory(workspace.resolve("staging"));
      Path staged = Files.writeString(staging.resolve("segment.tar.gz"), "staged");
      Path sibling = Files.writeString(workspace.resolve("example.tar.gz"), "sibling");
      Path alias = Files.createSymbolicLink(staging.resolve("example.tar.gz"), sibling);
      Path tableAlias = Files.createSymbolicLink(store.resolve("other"), tableRoot);
      StoredSegmentSourcePolicy policy = policy(localUri(store), List.of(localUri(staging)), () -> null);

      URI managedUri = URI.create(localUri(managed.toRealPath()));
      assertEquals(policy.validate(localUri(managed), TABLE, SEGMENT), managedUri);
      assertEquals(policy.validate(URI.create(localUri(managed)).getRawPath(), TABLE, SEGMENT), managedUri);
      String plusTableSource = URIUtils.getUri(localUri(store), "metrics+archive", "segment.tar.gz").toString();
      assertEquals(policy.validate(plusTableSource, "metrics+archive_OFFLINE", SEGMENT),
          URI.create(localUri(plusTableSegment.toRealPath())));
      assertThrows(IllegalArgumentException.class,
          () -> policy.validate(plusTableSource, "metrics%20archive_OFFLINE", SEGMENT));
      assertEquals(policy.validate(localUri(staged), TABLE, SEGMENT), URI.create(localUri(staged.toRealPath())));
      assertThrows(IllegalArgumentException.class, () -> policy.validate(localUri(managed), "other_OFFLINE", SEGMENT));
      assertThrows(IllegalArgumentException.class,
          () -> policy.validate(localUri(tableAlias.resolve(managed.getFileName())), "other_OFFLINE", SEGMENT));
      assertThrows(IllegalArgumentException.class, () -> policy.validate(localUri(sibling), TABLE, SEGMENT));
      assertThrows(IllegalArgumentException.class, () -> policy.validate(localUri(alias), TABLE, SEGMENT));
    } finally {
      FileUtils.deleteDirectory(workspace.toFile());
    }
  }

  @Test
  public void testConfiguredPrefixesAndNativeStorage() {
    StoredSegmentSourcePolicy policy = policy(null, List.of("https://staging.example.test/uploads/"), () -> {
      throw new AssertionError("Only managed URLs should require controller discovery");
    });
    String stagingSource = "https://staging.example.test/uploads/example.tar.gz?token=value";
    String nativeStorage = "s3://example-bucket/pinot/metrics/example.tar.gz";
    assertEquals(policy.validate(stagingSource, TABLE, SEGMENT), URI.create(stagingSource));
    assertEquals(policy.validate(nativeStorage, TABLE, SEGMENT), URI.create(nativeStorage));
    assertThrows(IllegalArgumentException.class,
        () -> policy.validate("https://staging.example.test/uploads-other/example.tar.gz", TABLE, SEGMENT));
    assertThrows(IllegalArgumentException.class,
        () -> policy(null, List.of("https://staging.example.test/uploads/?token=value"), () -> null));
    assertThrows(IllegalArgumentException.class,
        () -> policy.validate("https://staging.example.test/uploads/example.tar.gz;version=1", TABLE, SEGMENT));
    assertThrows(IllegalArgumentException.class,
        () -> policy.validate("https://staging.example.test/uploads/example.tar.gz%3Bversion=1", TABLE, SEGMENT));
    assertThrows(IllegalArgumentException.class, () -> policy.validate("peer://server.example.test/segment", TABLE,
        SEGMENT));
  }

  private static StoredSegmentSourcePolicy policy(String store, List<String> sources,
      Supplier<HelixDataAccessor> accessor) {
    InstanceDataManagerConfig config = mock(InstanceDataManagerConfig.class);
    when(config.getSegmentStoreUri()).thenReturn(store);
    when(config.getSegmentDownloadAllowedSources()).thenReturn(sources);
    return new StoredSegmentSourcePolicy(config, accessor);
  }

  private static String localUri(Path path) {
    return path.toUri().toASCIIString().replace("+", "%2B");
  }
}
