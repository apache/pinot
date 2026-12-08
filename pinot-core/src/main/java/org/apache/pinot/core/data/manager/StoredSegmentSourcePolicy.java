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

import com.google.common.base.Suppliers;
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheLoader;
import com.google.common.cache.LoadingCache;
import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import javax.annotation.Nullable;
import org.apache.helix.HelixDataAccessor;
import org.apache.helix.HelixManager;
import org.apache.helix.PropertyKey;
import org.apache.helix.model.InstanceConfig;
import org.apache.helix.model.LiveInstance;
import org.apache.pinot.common.helix.ExtraInstanceConfig;
import org.apache.pinot.common.utils.URIUtils;
import org.apache.pinot.spi.config.instance.InstanceDataManagerConfig;
import org.apache.pinot.spi.filesystem.LocalPinotFS;
import org.apache.pinot.spi.filesystem.PinotFSFactory;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.builder.TableNameBuilder;


/// Authorizes stored segment locations before server-side retrieval. Instances are thread-safe and keep a short-lived
/// snapshot of controller endpoints to avoid a Helix lookup for every segment download.
public final class StoredSegmentSourcePolicy {
  private static final String NOT_ALLOWED = "Stored segment source is not allowed";
  private static final String FILE = PinotFSFactory.LOCAL_PINOT_FS_SCHEME;
  private static final Pattern DOT_SEGMENT = Pattern.compile("(^|/)\\.{1,2}([/;]|$)");

  private static final Duration CONTROLLER_ORIGINS_TTL = Duration.ofSeconds(30);

  // Weak keys compare manager identity and allow unused managers to be garbage collected.
  // The cached origins are immutable and do not retain the manager.
  private static final LoadingCache<HelixManager, Set<HttpOrigin>> CONTROLLER_ORIGINS_BY_MANAGER =
      CacheBuilder.newBuilder().weakKeys().expireAfterWrite(CONTROLLER_ORIGINS_TTL)
          .build(CacheLoader.from(manager -> getControllerOrigins(manager.getHelixDataAccessor())));

  @Nullable
  private final Path _localSegmentStore;
  private final AllowedSources _allowedSources;
  private final Supplier<Set<HttpOrigin>> _controllerOrigins;

  public StoredSegmentSourcePolicy(InstanceDataManagerConfig config, Supplier<HelixDataAccessor> dataAccessor) {
    this(Suppliers.memoizeWithExpiration(() -> getControllerOrigins(dataAccessor.get()), CONTROLLER_ORIGINS_TTL),
        config);
  }

  StoredSegmentSourcePolicy(InstanceDataManagerConfig config, HelixManager helixManager) {
    this(() -> CONTROLLER_ORIGINS_BY_MANAGER.getUnchecked(helixManager), config);
  }

  private StoredSegmentSourcePolicy(Supplier<Set<HttpOrigin>> controllerOrigins, InstanceDataManagerConfig config) {
    String segmentStore = config.getSegmentStoreUri();
    _localSegmentStore = segmentStore == null || segmentStore.isBlank() ? null : getLocalSegmentStore(segmentStore);
    _allowedSources = parseConfiguredSources(config.getSegmentDownloadAllowedSources());
    _controllerOrigins = controllerOrigins;
  }

  /// Validates the server's configured sources at startup, without consulting storage or Helix.
  public static void validateConfiguredSources(List<String> sources) {
    parseConfiguredSources(sources);
  }

  private static AllowedSources parseConfiguredSources(List<String> sources) {
    List<Path> localStagingRoots = new ArrayList<>();
    List<HttpPrefix> httpPrefixes = new ArrayList<>();
    for (int i = 0; i < sources.size(); i++) {
      try {
        URI source = URI.create(sources.get(i));
        if (source.getRawQuery() != null) {
          throw notAllowed();
        }
        if (isHttp(source)) {
          httpPrefixes.add(new HttpPrefix(HttpOrigin.from(source), httpPath(source)));
        } else if (source.getScheme() == null || FILE.equalsIgnoreCase(source.getScheme())) {
          localStagingRoots.add(localPath(source));
        } else {
          throw notAllowed();
        }
      } catch (IllegalArgumentException e) {
        // Use the position to identify the entry without logging URI credentials or query parameters.
        throw new IllegalArgumentException("Invalid URI in "
            + CommonConstants.Server.CONFIG_OF_SEGMENT_DOWNLOAD_ALLOWED_SOURCES + " (entry " + (i + 1) + ")");
      }
    }
    return new AllowedSources(List.copyOf(localStagingRoots), List.copyOf(httpPrefixes));
  }

  public URI validate(@Nullable String location, String tableNameWithType, String segmentName) {
    URI source;
    try {
      source = URI.create(location == null ? "" : location);
    } catch (IllegalArgumentException e) {
      throw notAllowed();
    }
    String scheme = source.getScheme();
    String rawTableName = TableNameBuilder.extractRawTableName(tableNameWithType);
    if (isHttp(source)) {
      HttpOrigin origin = HttpOrigin.from(source);
      // Preserve the exact encoding Pinot uses in managed URLs, including encoded literal percent signs.
      boolean managedPath = source.getRawQuery() == null && isName(rawTableName) && rawTableName.indexOf('%') < 0
          && rawTableName.indexOf(';') < 0 && isName(segmentName)
          && URIUtils.constructDownloadUrl("", rawTableName, segmentName).equals(source.getRawPath())
          && !DOT_SEGMENT.matcher(source.getPath()).find();
      String path = managedPath ? source.getPath() : httpPath(source);
      for (HttpPrefix prefix : _allowedSources.httpPrefixes()) {
        if (prefix.matches(origin, path)) {
          return source;
        }
      }
      if (managedPath && _controllerOrigins.get().contains(origin)) {
        return source;
      }
      throw notAllowed();
    }
    if (scheme == null || FILE.equalsIgnoreCase(scheme)) {
      return validateLocal(source, rawTableName);
    }
    // Peer-only metadata uses the empty marker. Peer URLs are discovered separately from Helix.
    if ("peer".equalsIgnoreCase(scheme) || PinotFSFactory.isSchemeRegisteredWith(scheme, LocalPinotFS.class)) {
      throw notAllowed();
    }
    return source;
  }

  private URI validateLocal(URI source, String rawTableName) {
    Path path = localPath(source);
    if (_localSegmentStore != null && isName(rawTableName)) {
      // LocalPinotFS form-decodes '+' in the managed URI. Keep the table name a literal path component otherwise.
      Path tableRoot = _localSegmentStore.resolve(rawTableName.replace('+', ' '));
      Path allowedPath = resolveWithin(path, tableRoot, _localSegmentStore);
      if (allowedPath != null) {
        return toLocalUri(allowedPath);
      }
    }
    for (Path root : _allowedSources.localStagingRoots()) {
      Path allowedPath = resolveWithin(path, root, root);
      if (allowedPath != null) {
        return toLocalUri(allowedPath);
      }
    }
    throw notAllowed();
  }

  @Nullable
  private static Path resolveWithin(Path path, Path root, Path boundary) {
    try {
      Path realRoot = root.toRealPath();
      Path realBoundary = boundary.toRealPath();
      if ((!path.startsWith(root) && !path.startsWith(realRoot))
          || !realRoot.equals(realBoundary.resolve(boundary.relativize(root)))) {
        return null;
      }
      Path realPath = path.toRealPath();
      return !realPath.equals(realRoot) && realPath.startsWith(realRoot) && Files.isRegularFile(realPath)
          ? realPath : null;
    } catch (IOException e) {
      // Missing or unreadable sources are unavailable and can fall back to peers.
      return null;
    }
  }

  @Nullable
  private static Path getLocalSegmentStore(String value) {
    try {
      URI uri = URI.create(value);
      return uri.getScheme() == null || FILE.equalsIgnoreCase(uri.getScheme()) ? localPath(uri) : null;
    } catch (IllegalArgumentException e) {
      // Other storage URI forms still use their existing fetchers. Invalid local roots authorize no local sources.
      return null;
    }
  }

  private static Path localPath(URI uri) {
    String rawPath = uri.getRawPath();
    if (rawPath == null || uri.getRawAuthority() != null || uri.getRawQuery() != null
        || uri.getRawFragment() != null) {
      throw notAllowed();
    }
    try {
      // LocalPinotFS form-decodes the raw path, including '+'.
      Path path = Path.of(URIUtils.decode(rawPath));
      if (path.isAbsolute() && path.equals(path.normalize())) {
        return path;
      }
    } catch (IllegalArgumentException e) {
      throw notAllowed();
    }
    throw notAllowed();
  }

  private static URI toLocalUri(Path path) {
    return URI.create(path.toUri().toASCIIString().replace("+", "%2B"));
  }

  private static String httpPath(URI uri) {
    String rawPath = uri.getRawPath();
    String path = uri.getPath();
    if (path.indexOf('%') >= 0 || path.indexOf('\\') >= 0 || path.indexOf(';') >= 0 || DOT_SEGMENT.matcher(path).find()
        || path.chars().anyMatch(Character::isISOControl) || rawPath.toLowerCase(Locale.ROOT).contains("%2f")) {
      throw notAllowed();
    }
    return path.isEmpty() ? "/" : path;
  }

  private static boolean isName(String name) {
    return !name.isEmpty() && !name.equals(".") && !name.equals("..") && name.indexOf('/') < 0
        && name.indexOf('\\') < 0 && name.chars().noneMatch(Character::isISOControl);
  }

  private static boolean isHttp(URI source) {
    return CommonConstants.HTTP_PROTOCOL.equalsIgnoreCase(source.getScheme())
        || CommonConstants.HTTPS_PROTOCOL.equalsIgnoreCase(source.getScheme());
  }

  private static Set<HttpOrigin> getControllerOrigins(HelixDataAccessor accessor) {
    if (accessor == null) {
      return Set.of();
    }
    Set<HttpOrigin> origins = new HashSet<>();
    PropertyKey.Builder keys = accessor.keyBuilder();
    List<PropertyKey> controllerKeys = accessor.getChildNames(keys.instanceConfigs()).stream()
        .filter(name -> name.startsWith(CommonConstants.Helix.PREFIX_OF_CONTROLLER_INSTANCE))
        .map(keys::instanceConfig).toList();
    for (InstanceConfig instance : accessor.<InstanceConfig>getProperty(controllerKeys, true)) {
      if (instance != null && instance.getInstanceName().startsWith(CommonConstants.Helix.PREFIX_OF_CONTROLLER_INSTANCE)
          && instance.containsTag(CommonConstants.Helix.CONTROLLER_INSTANCE)) {
        ExtraInstanceConfig extraConfig = new ExtraInstanceConfig(instance);
        addOrigin(origins, CommonConstants.HTTP_PROTOCOL, instance.getHostName(), instance.getPort());
        addOrigin(origins, CommonConstants.HTTPS_PROTOCOL, instance.getHostName(), extraConfig.getTlsPort());
        addControllerVip(origins, extraConfig.getControllerVipUrl());
      }
    }
    // In legacy deployments the cluster leader need not have a tagged controller participant.
    LiveInstance leader = accessor.getProperty(keys.controllerLeader());
    if (leader != null) {
      String instanceName = leader.getInstanceName();
      int portSeparator = instanceName.lastIndexOf('_');
      if (portSeparator > 0) {
        addOrigin(origins, CommonConstants.HTTP_PROTOCOL, instanceName.substring(0, portSeparator),
            instanceName.substring(portSeparator + 1));
      }
    }
    return Set.copyOf(origins);
  }

  private static void addControllerVip(Set<HttpOrigin> origins, @Nullable String vipUrl) {
    if (vipUrl != null) {
      try {
        URI vip = URI.create(vipUrl);
        if (isHttp(vip) && vip.getRawQuery() == null && (vip.getPath().isEmpty() || "/".equals(vip.getPath()))) {
          origins.add(HttpOrigin.from(vip));
        }
      } catch (IllegalArgumentException e) {
        // Ignore incomplete controller registrations.
      }
    }
  }

  private static void addOrigin(Set<HttpOrigin> origins, String scheme, @Nullable String host, @Nullable String port) {
    if (host != null && !host.isBlank() && port != null) {
      try {
        int parsedPort = Integer.parseInt(port);
        if (parsedPort > 0 && parsedPort <= 65535) {
          // URI.getHost() retains brackets for IPv6 literals.
          if (host.indexOf(':') >= 0 && !host.startsWith("[")) {
            host = "[" + host + "]";
          }
          origins.add(new HttpOrigin(scheme, host.toLowerCase(Locale.ROOT), parsedPort));
        }
      } catch (NumberFormatException e) {
        // Ignore incomplete controller registrations.
      }
    }
  }

  private static IllegalArgumentException notAllowed() {
    return new IllegalArgumentException(NOT_ALLOWED);
  }

  private record AllowedSources(List<Path> localStagingRoots, List<HttpPrefix> httpPrefixes) {
  }

  private record HttpPrefix(HttpOrigin origin, String path) {
    private boolean matches(HttpOrigin sourceOrigin, String sourcePath) {
      String directory = path.endsWith("/") ? path : path + "/";
      return origin.equals(sourceOrigin) && (sourcePath.equals(path) || sourcePath.startsWith(directory));
    }
  }

  private record HttpOrigin(String scheme, String host, int port) {
    private static HttpOrigin from(URI source) {
      String host = source.getHost();
      int port = source.getPort();
      if (host == null || source.getRawUserInfo() != null || source.getRawFragment() != null || port == 0
          || port > 65535) {
        throw notAllowed();
      }
      String scheme = source.getScheme().toLowerCase(Locale.ROOT);
      if (port < 0) {
        port = CommonConstants.HTTPS_PROTOCOL.equals(scheme) ? 443 : 80;
      }
      return new HttpOrigin(scheme, host.toLowerCase(Locale.ROOT), port);
    }
  }
}
