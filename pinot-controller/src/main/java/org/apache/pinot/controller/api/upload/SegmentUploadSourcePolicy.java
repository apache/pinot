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
package org.apache.pinot.controller.api.upload;

import com.google.common.base.Preconditions;
import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.regex.Pattern;
import javax.annotation.Nullable;
import org.apache.pinot.common.utils.URIUtils;
import org.apache.pinot.controller.ControllerConf;
import org.apache.pinot.spi.filesystem.LocalPinotFS;
import org.apache.pinot.spi.filesystem.PinotFS;
import org.apache.pinot.spi.filesystem.PinotFSFactory;
import org.apache.pinot.spi.plugin.PluginManager;


/// Immutable policy for caller-supplied segment upload sources. The controller's table directory is trusted for
/// native filesystem operations. Additional staging prefixes and HTTP destinations are configured by the operator.
public final class SegmentUploadSourcePolicy {
  private static final String NOT_ALLOWED = "Segment upload source URI is not allowed";
  private static final Pattern DOT_SEGMENT = Pattern.compile("(?:^|/)\\.{1,2}(?:/|$)");
  private static final Pattern ENCODED_OCTET = Pattern.compile("%[0-9a-fA-F]{2}");

  private final URI _dataDir;
  private final List<URI> _allowedSources;

  public SegmentUploadSourcePolicy(URI dataDir, List<String> allowedSources) {
    _dataDir = dataDir;
    _allowedSources = allowedSources.stream().map(SegmentUploadSourcePolicy::parseAllowedSource).toList();
  }

  public enum Mode {
    URI_REFERENCE,
    URI_COPY,
    SEGMENT_REFERENCE,
    METADATA_REFERENCE,
    METADATA_COPY
  }

  /// Validates all configured prefixes, including table-specific ones, without accessing storage.
  public static void validateConfiguredSources(ControllerConf config) {
    config.getAllSegmentUploadAllowedSources().forEach(SegmentUploadSourcePolicy::parseAllowedSource);
  }

  /// Returns the approved source for the operation. HTTP(S) callers must also enforce network destination policy
  /// when they connect. The returned local URI uses the resolved path that passed validation.
  public URI validate(URI source, @Nullable String rawTableName, Mode mode) {
    validateShape(source);
    if (isHttp(source)) {
      Preconditions.checkArgument(mode == Mode.URI_COPY
          && _allowedSources.stream().anyMatch(prefix -> matchesHttp(source, prefix)), NOT_ALLOWED);
      return source;
    }

    String scheme = source.getScheme();
    boolean sameScheme = scheme.equals(_dataDir.getScheme());
    boolean metadata = mode == Mode.METADATA_COPY || mode == Mode.METADATA_REFERENCE;
    Preconditions.checkArgument(isAbsoluteStoragePath(source) && (mode != Mode.METADATA_COPY || sameScheme)
        && ((metadata && sameScheme) || PinotFSFactory.isSchemeSupported(scheme)), NOT_ALLOWED);
    if (rawTableName != null) {
      Preconditions.checkArgument(isValidTableName(rawTableName), NOT_ALLOWED);
    }
    String managedTable = sameScheme ? rawTableName : null;
    boolean local = PinotFSFactory.isSchemeRegisteredWith(scheme, LocalPinotFS.class);
    if (PinotFSFactory.LOCAL_PINOT_FS_SCHEME.equals(scheme)) {
      Preconditions.checkArgument(local && mode != Mode.URI_COPY && mode != Mode.URI_REFERENCE
          && source.getRawAuthority() == null, NOT_ALLOWED);
      return validateLocal(source, managedTable, metadata);
    }

    Preconditions.checkArgument(!local, NOT_ALLOWED);
    URI tableDir = managedTable != null ? URI.create(asDirectory(_dataDir.toString()) + managedTable) : null;
    boolean bucketFileSystem = usesUriBucket(scheme);
    boolean hadoopFileSystem = ("hdfs".equals(scheme) || "viewfs".equals(scheme))
        && isRegisteredFileSystem(scheme, "pinot-hdfs", "HadoopPinotFS");
    boolean sameAuthority = Objects.equals(source.getRawAuthority(), _dataDir.getRawAuthority());
    // Copy operations use the deep-store namespace. Hadoop references on another scheme use their own filesystem.
    boolean configuredNamespace = !metadata || sameAuthority || bucketFileSystem || (!sameScheme && hadoopFileSystem);
    Preconditions.checkArgument((tableDir != null
        && isRemoteStagingSource(source, tableDir, true, bucketFileSystem, hadoopFileSystem))
        || (configuredNamespace && _allowedSources.stream()
            .anyMatch(prefix -> isRemoteStagingSource(source, prefix, false, bucketFileSystem, hadoopFileSystem))),
        NOT_ALLOWED);
    return source;
  }

  private URI validateLocal(URI source, @Nullable String rawTableName, boolean allowMissing) {
    try {
      Path sourcePath = resolveLocalStoragePath(source);
      Preconditions.checkArgument(Files.isRegularFile(sourcePath, LinkOption.NOFOLLOW_LINKS)
          || (allowMissing && Files.notExists(sourcePath, LinkOption.NOFOLLOW_LINKS)), NOT_ALLOWED);
      if (rawTableName != null) {
        Path managedRoot = localStoragePath(_dataDir).toRealPath().resolve(URIUtils.decode(rawTableName));
        if (managedRoot.equals(sourcePath.getParent())) {
          // Preserve the controller's URI spelling for in-place pushes and their sidecar checks.
          return URIUtils.getUri(_dataDir.toString(), rawTableName,
              URIUtils.encode(sourcePath.getFileName().toString()));
        }
      }
      if (_allowedSources.stream().anyMatch(prefix -> isLocalStagingSource(sourcePath, prefix))) {
        return URI.create(sourcePath.toUri().toASCIIString().replace("+", "%2B"));
      }
    } catch (IOException e) {
      throw new IllegalArgumentException(NOT_ALLOWED);
    }
    throw new IllegalArgumentException(NOT_ALLOWED);
  }

  private static boolean isValidTableName(String name) {
    return !name.isEmpty() && !name.equals(".") && !name.equals("..")
        && name.indexOf('/') < 0 && name.indexOf('\\') < 0 && name.indexOf('%') < 0 && name.indexOf('?') < 0
        && name.indexOf('#') < 0;
  }

  private static boolean isAbsoluteStoragePath(URI uri) {
    return uri.getRawPath() != null && uri.getRawPath().startsWith("/")
        && uri.getRawQuery() == null && uri.getRawFragment() == null;
  }

  private static Path localStoragePath(URI uri) {
    // Match LocalPinotFS, which form-decodes the raw URI path.
    return new File(URIUtils.decode(uri.getRawPath())).toPath();
  }

  private static Path resolveLocalStoragePath(URI uri)
      throws IOException {
    Path path = localStoragePath(uri);
    if (!path.isAbsolute() || !path.equals(path.normalize())) {
      throw new IllegalArgumentException("Storage path must be normalized");
    }
    // An idempotent upload can arrive after staging cleanup. Resolve all existing ancestors, including symlinks,
    // while allowing the missing portion to remain absent. A dangling symlink fails to resolve.
    Path existing = path;
    while (existing.getParent() != null && Files.notExists(existing, LinkOption.NOFOLLOW_LINKS)) {
      existing = existing.getParent();
    }
    return existing.toRealPath().resolve(existing.relativize(path));
  }

  private static boolean isLocalStagingSource(Path source, URI prefix) {
    if (!PinotFSFactory.LOCAL_PINOT_FS_SCHEME.equals(prefix.getScheme())) {
      return false;
    }
    try {
      Path root = resolveLocalStoragePath(prefix);
      return !source.equals(root) && source.startsWith(root);
    } catch (IOException | IllegalArgumentException e) {
      // An unavailable staging directory does not grant access.
      return false;
    }
  }

  private static boolean usesUriBucket(String scheme) {
    // S3 and GCS select the bucket from the URI. Other plugins can use a single configured namespace regardless
    // of the authority, so only accept alternate authorities when the corresponding plugin is registered.
    return switch (scheme) {
      case "s3", "s3a" -> isRegisteredFileSystem(scheme, "pinot-s3", "S3PinotFS");
      case "gs" -> isRegisteredFileSystem(scheme, "pinot-gcs", "GcsPinotFS");
      default -> false;
    };
  }

  private static boolean isRegisteredFileSystem(String scheme, String pluginName, String simpleClassName) {
    String className = "org.apache.pinot.plugin.filesystem." + simpleClassName;
    return isRegisteredFileSystem(scheme, className) || isRegisteredFileSystem(scheme, pluginName + ":" + className);
  }

  private static boolean isRegisteredFileSystem(String scheme, String className) {
    try {
      Class<? extends PinotFS> pluginClass = PluginManager.get().loadClass(className).asSubclass(PinotFS.class);
      return PinotFSFactory.isSchemeRegisteredWith(scheme, pluginClass);
    } catch (Exception | LinkageError e) {
      // The optional plugin or plugin realm may be absent.
      return false;
    }
  }

  private static boolean isRemoteStagingSource(URI source, URI root, boolean directChild, boolean collapseSeparators,
      boolean hadoopFileSystem) {
    if (hadoopFileSystem) {
      // Hadoop's Path normalizes repeated separators before accessing the filesystem.
      source = source.normalize();
      root = root.normalize();
    }
    // Some plugins form-decode the raw URI path. Require containment under both path interpretations.
    return source.getScheme().equals(root.getScheme())
        && Objects.equals(source.getRawAuthority(), root.getRawAuthority()) && isAbsoluteStoragePath(root)
        && isStagingPath(source.getPath(), root.getPath(), directChild, collapseSeparators)
        && isStagingPath(URIUtils.decode(source.getRawPath()), URIUtils.decode(root.getRawPath()), directChild,
            collapseSeparators);
  }

  private static boolean isStagingPath(String source, String root, boolean directChild, boolean collapseSeparators) {
    Path sourcePath = Path.of(source);
    Path rootPath = Path.of(root);
    if (!isNormalizedStoragePath(source, sourcePath) || !isNormalizedStoragePath(root, rootPath)) {
      return false;
    }
    if (collapseSeparators) {
      return directChild ? rootPath.equals(sourcePath.getParent())
          : !rootPath.equals(sourcePath) && sourcePath.startsWith(rootPath);
    }
    String prefix = root.endsWith("/") ? root : root + "/";
    return source.startsWith(prefix) && source.length() > prefix.length() && !source.endsWith("/")
        && (!directChild || source.indexOf('/', prefix.length()) < 0);
  }

  private static boolean isNormalizedStoragePath(String path, Path storagePath) {
    // A literal percent is valid in an object key. A remaining escape could change the path if decoded again.
    return !ENCODED_OCTET.matcher(path).find() && path.indexOf('\\') < 0
        && storagePath.equals(storagePath.normalize());
  }

  private static URI parseAllowedSource(String value) {
    try {
      URI uri = URIUtils.getUri(value);
      validateShape(uri);
      Preconditions.checkArgument(uri.getRawQuery() == null, NOT_ALLOWED);
      if (!isHttp(uri)) {
        if (uri.getRawAuthority() != null && uri.getRawPath().isEmpty()
            && !PinotFSFactory.LOCAL_PINOT_FS_SCHEME.equals(uri.getScheme())) {
          uri = URI.create(value + "/");
        }
        Preconditions.checkArgument(isAbsoluteStoragePath(uri), NOT_ALLOWED);
        if (PinotFSFactory.LOCAL_PINOT_FS_SCHEME.equals(uri.getScheme())) {
          Path path = localStoragePath(uri);
          Preconditions.checkArgument(uri.getRawAuthority() == null && path.isAbsolute()
              && path.equals(path.normalize()), NOT_ALLOWED);
        } else {
          String path = uri.getPath();
          String decodedPath = URIUtils.decode(uri.getRawPath());
          Preconditions.checkArgument(isNormalizedStoragePath(path, Path.of(path))
              && isNormalizedStoragePath(decodedPath, Path.of(decodedPath)), NOT_ALLOWED);
        }
      }
      return uri;
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException("Invalid URI in " + ControllerConf.SEGMENT_UPLOAD_ALLOWED_SOURCES);
    }
  }

  private static void validateShape(URI uri) {
    String path = uri.getPath();
    Preconditions.checkArgument(uri.isAbsolute() && !uri.isOpaque() && uri.getRawFragment() == null && path != null
        && path.indexOf('\\') < 0 && !DOT_SEGMENT.matcher(path).find()
        && path.chars().noneMatch(Character::isISOControl), NOT_ALLOWED);
    if (isHttp(uri)) {
      // Avoid interpreting an encoded separator or repeatedly decoded path differently at the destination.
      int port = uri.getPort();
      Preconditions.checkArgument(uri.getScheme().equals(uri.getScheme().toLowerCase(Locale.ROOT))
          && uri.getHost() != null && uri.getRawUserInfo() == null && port != 0 && port <= 65535
          && path.indexOf('%') < 0 && !uri.getRawPath().toLowerCase(Locale.ROOT).contains("%2f"), NOT_ALLOWED);
    }
  }

  private static boolean isHttp(URI uri) {
    return "http".equalsIgnoreCase(uri.getScheme()) || "https".equalsIgnoreCase(uri.getScheme());
  }

  private static boolean matchesHttp(URI source, URI prefix) {
    String path = source.getPath().isEmpty() ? "/" : source.getPath();
    return source.getScheme().equals(prefix.getScheme()) && source.getHost().equalsIgnoreCase(prefix.getHost())
        && effectivePort(source) == effectivePort(prefix)
        && (prefix.getPath().isEmpty() || path.equals(prefix.getPath()) || isWithin(path, prefix.getPath()));
  }

  private static int effectivePort(URI uri) {
    int port = uri.getPort();
    return port >= 0 ? port : "https".equals(uri.getScheme()) ? 443 : 80;
  }

  private static boolean isWithin(String path, String directory) {
    String prefix = asDirectory(directory);
    return path.length() > prefix.length() && path.startsWith(prefix);
  }

  private static String asDirectory(String path) {
    return path.endsWith("/") ? path : path + "/";
  }
}
