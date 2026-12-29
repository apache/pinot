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

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import javax.annotation.Nullable;
import org.apache.helix.HelixDataAccessor;
import org.apache.helix.HelixManager;
import org.apache.pinot.common.utils.URIUtils;
import org.apache.pinot.common.utils.URIUtils.HttpOrigin;
import org.apache.pinot.common.utils.fetcher.SegmentFetcherFactory;
import org.apache.pinot.spi.config.instance.InstanceDataManagerConfig;
import org.apache.pinot.spi.filesystem.LocalPinotFS;
import org.apache.pinot.spi.filesystem.PinotFSFactory;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.builder.TableNameBuilder;
import org.apache.pinot.spi.utils.retry.AttemptFailureException;


/// Thread-safe policy that authorizes stored segment locations before server-side retrieval.
public final class StoredSegmentSourcePolicy {
  private static final String NOT_ALLOWED = "Stored segment source is not allowed";
  private static final String FILE = PinotFSFactory.LOCAL_PINOT_FS_SCHEME;
  private static final Pattern DOT_SEGMENT = Pattern.compile("(^|/)\\.{1,2}([/;]|$)");

  @Nullable
  private final Path _localSegmentStore;
  private final AllowedSources _allowedSources;
  private final ControllerOriginResolver _controllerOrigins;
  private final Supplier<HelixDataAccessor> _dataAccessor;

  public StoredSegmentSourcePolicy(InstanceDataManagerConfig config, Supplier<HelixDataAccessor> dataAccessor) {
    this(config, new ControllerOriginResolver(), dataAccessor);
  }

  StoredSegmentSourcePolicy(InstanceDataManagerConfig config, HelixManager helixManager) {
    this(config, ControllerOriginResolver.forManager(helixManager), helixManager::getHelixDataAccessor);
  }

  private StoredSegmentSourcePolicy(InstanceDataManagerConfig config, ControllerOriginResolver controllerOrigins,
      Supplier<HelixDataAccessor> dataAccessor) {
    String segmentStore = config.getSegmentStoreUri();
    _localSegmentStore = segmentStore == null || segmentStore.isBlank() ? null : getLocalSegmentStore(segmentStore);
    _allowedSources = parseConfiguredSources(config.getSegmentDownloadAllowedSources());
    _controllerOrigins = controllerOrigins;
    _dataAccessor = dataAccessor;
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
        if (URIUtils.isHttp(source)) {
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
    if (URIUtils.isHttp(source)) {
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
      if (managedPath && _controllerOrigins.contains(origin, _dataAccessor)) {
        return source;
      }
      throw notAllowed();
    }
    if (scheme == null || FILE.equalsIgnoreCase(scheme)) {
      return validateLocal(localPath(source), rawTableName);
    }
    // Peer-only metadata uses the empty marker. Peer URLs are discovered separately from Helix.
    if ("peer".equalsIgnoreCase(scheme) || PinotFSFactory.isSchemeRegisteredWith(scheme, LocalPinotFS.class)) {
      throw notAllowed();
    }
    return source;
  }

  URI validateLocal(Path path, String rawTableName) {
    // Use one retry window across all roots. Only an I/O failure on a candidate path warrants another attempt.
    AtomicReference<Path> result = new AtomicReference<>();
    try {
      SegmentFetcherFactory.getLocalPathRetryPolicy().attempt(() -> {
        try {
          result.set(resolveLocal(path, rawTableName));
          return true;
        } catch (IOException e) {
          return false;
        }
      });
    } catch (AttemptFailureException e) {
      if (e.getCause() instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      throw notAllowed();
    }
    if (result.get() == null) {
      throw notAllowed();
    }
    return URIUtils.toLocalUri(result.get());
  }

  @Nullable
  private Path resolveLocal(Path path, String rawTableName)
      throws IOException {
    if (_localSegmentStore != null && isName(rawTableName)) {
      // LocalPinotFS form-decodes '+' in the managed URI. Keep the table name a literal path component otherwise.
      Path tableRoot = _localSegmentStore.resolve(rawTableName.replace('+', ' '));
      Path allowedPath = resolveWithin(path, tableRoot, _localSegmentStore);
      if (allowedPath != null) {
        return allowedPath;
      }
    }
    for (Path root : _allowedSources.localStagingRoots()) {
      Path allowedPath = resolveWithin(path, root, root);
      if (allowedPath != null) {
        return allowedPath;
      }
    }
    return null;
  }

  @Nullable
  private static Path resolveWithin(Path path, Path root, Path boundary)
      throws IOException {
    Path realRoot;
    try {
      realRoot = root.toRealPath();
    } catch (IOException e) {
      if (path.startsWith(root)) {
        throw e;
      }
      return null;
    }
    if (!path.startsWith(root) && !path.startsWith(realRoot)) {
      return null;
    }
    if (!root.equals(boundary) && !realRoot.equals(boundary.toRealPath().resolve(boundary.relativize(root)))) {
      return null;
    }
    Path realPath = path.toRealPath();
    if (realPath.equals(realRoot) || !realPath.startsWith(realRoot)) {
      return null;
    }
    return Files.readAttributes(realPath, BasicFileAttributes.class).isRegularFile() ? realPath : null;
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
      Path path = URIUtils.toLocalPath(uri);
      if (path.isAbsolute() && path.equals(path.normalize())) {
        return path;
      }
    } catch (IllegalArgumentException e) {
      throw notAllowed();
    }
    throw notAllowed();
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
}
