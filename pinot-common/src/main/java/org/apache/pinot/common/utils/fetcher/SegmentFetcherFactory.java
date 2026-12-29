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
package org.apache.pinot.common.utils.fetcher;

import java.io.File;
import java.net.URI;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import javax.annotation.Nullable;
import org.apache.pinot.common.auth.AuthConfig;
import org.apache.pinot.common.auth.AuthProviderUtils;
import org.apache.pinot.common.utils.URIUtils;
import org.apache.pinot.spi.crypt.PinotCrypter;
import org.apache.pinot.spi.crypt.PinotCrypterFactory;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.filesystem.PinotFSFactory;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.retry.RetryPolicies;
import org.apache.pinot.spi.utils.retry.RetryPolicy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


public class SegmentFetcherFactory {
  private SegmentFetcherFactory() {
  }

  public static final String SEGMENT_FETCHER_CLASS_KEY_SUFFIX = ".class";
  public static final String PROTOCOLS_KEY = "protocols";
  public static final String ENCODED_SUFFIX = ".enc";

  private static final Logger LOGGER = LoggerFactory.getLogger(SegmentFetcherFactory.class);
  private static final Map<String, SegmentFetcher> SEGMENT_FETCHER_MAP = new HashMap<>();
  private static final SegmentFetcher HTTP_SEGMENT_FETCHER = new HttpSegmentFetcher();
  private static final SegmentFetcher HTTPS_SEGMENT_FETCHER = new HttpsSegmentFetcher();
  private static final PinotFSSegmentFetcher PINOT_FS_SEGMENT_FETCHER = new PinotFSSegmentFetcher();

  /// Initializes the segment fetcher factory. This method should only be called once.
  public static void init(PinotConfiguration config)
      throws Exception {
    HTTP_SEGMENT_FETCHER.init(config); // directly, without sub-namespace
    HTTPS_SEGMENT_FETCHER.init(config); // directly, without sub-namespace
    PINOT_FS_SEGMENT_FETCHER.init(config); // directly, without sub-namespace

    List<String> protocols = config.getProperty(PROTOCOLS_KEY, List.of());
    for (String protocol : protocols) {
      String segmentFetcherClassName = config.getProperty(protocol + SEGMENT_FETCHER_CLASS_KEY_SUFFIX);
      SegmentFetcher segmentFetcher;
      if (segmentFetcherClassName == null) {
        LOGGER.info("Segment fetcher class is not configured for protocol: {}, using default", protocol);
        switch (protocol) {
          case CommonConstants.HTTP_PROTOCOL:
            segmentFetcher = new HttpSegmentFetcher();
            break;
          case CommonConstants.HTTPS_PROTOCOL:
            segmentFetcher = new HttpsSegmentFetcher();
            break;
          default:
            segmentFetcher = new PinotFSSegmentFetcher();
            break;
        }
      } else {
        LOGGER.info("Creating segment fetcher for protocol: {} with class: {}", protocol, segmentFetcherClassName);
        segmentFetcher = (SegmentFetcher) Class.forName(segmentFetcherClassName).getConstructor().newInstance();
      }

      PinotConfiguration subConfig = config.subset(protocol);
      Map<String, Object> subConfigMap = subConfig.toMap();

      // Put global auth properties into sub-config if sub-config does not have auth properties
      AuthConfig authConfig = AuthProviderUtils.extractAuthConfig(config, CommonConstants.KEY_OF_AUTH);
      AuthConfig subAuthConfig = AuthProviderUtils.extractAuthConfig(subConfig, CommonConstants.KEY_OF_AUTH);
      if (subAuthConfig.getProperties().isEmpty() && !authConfig.getProperties().isEmpty()) {
        authConfig.getProperties()
            .forEach((key, value) -> subConfigMap.put(CommonConstants.KEY_OF_AUTH + "." + key, value));
      }

      segmentFetcher.init(new PinotConfiguration(subConfigMap));
      SEGMENT_FETCHER_MAP.put(protocol, segmentFetcher);
    }
  }

  /// Returns the segment fetcher associated with the given protocol, or the default segment fetcher
  /// ([HttpSegmentFetcher] for "http", [HttpsSegmentFetcher] for "https",
  /// [PinotFSSegmentFetcher] for other protocols).
  public static SegmentFetcher getSegmentFetcher(String protocol) {
    SegmentFetcher segmentFetcher = SEGMENT_FETCHER_MAP.get(protocol);
    if (segmentFetcher != null) {
      return segmentFetcher;
    } else {
      LOGGER.info("Segment fetcher is not configured for protocol: {}, using default", protocol);
      if (protocol == null) {
        return PINOT_FS_SEGMENT_FETCHER;
      }
      switch (protocol) {
        case CommonConstants.HTTP_PROTOCOL:
          return HTTP_SEGMENT_FETCHER;
        case CommonConstants.HTTPS_PROTOCOL:
          return HTTPS_SEGMENT_FETCHER;
        default:
          return PINOT_FS_SEGMENT_FETCHER;
      }
    }
  }

  /// Use the selected file fetcher's backoff for path resolution. Custom fetchers without retry settings
  /// fall back to the global PinotFS settings. Always validate once, even when fetch attempts are disabled.
  public static RetryPolicy getLocalPathRetryPolicy() {
    SegmentFetcher fileFetcher = getSegmentFetcher(PinotFSFactory.LOCAL_PINOT_FS_SCHEME);
    BaseSegmentFetcher fetcher = fileFetcher instanceof BaseSegmentFetcher base ? base : PINOT_FS_SEGMENT_FETCHER;
    return RetryPolicies.exponentialBackoffRetryPolicy(Math.max(1, fetcher._retryCount), fetcher._retryWaitMs,
        fetcher._retryDelayScaleFactor);
  }

  /// Fetches a segment from URI location to local.
  public static void fetchSegmentToLocal(URI uri, File dest)
      throws Exception {
    getSegmentFetcher(uri.getScheme()).fetchSegmentToLocal(uri, dest);
  }

  /// Fetches a segment for an upload after the caller validates the source against its upload policy.
  /// HTTP(S) uploads require a built-in fetcher so the transport can enforce destination checks and disable redirects.
  public static void fetchSegmentToLocalForUpload(URI uri, File dest)
      throws Exception {
    if (URIUtils.isHttp(uri)) {
      getGuardedHttpFetcher(uri).fetchSegmentToLocalForUpload(uri, dest);
    } else {
      fetchSegmentToLocal(uri, dest);
    }
  }

  /// Downloads a previously approved stored segment URI and optionally decrypts the downloaded file.
  public static void fetchAndDecryptStoredSegmentToLocal(URI uri, File dest, @Nullable String crypterName)
      throws Exception {
    fetchAndDecryptSegmentToLocal(uri, dest, crypterName, true);
  }

  private static void fetchAndDecryptSegmentToLocal(URI uri, File dest, @Nullable String crypterName, boolean stored)
      throws Exception {
    File downloadTarget = crypterName == null ? dest : new File(dest.getPath() + ENCODED_SUFFIX);
    if (stored && URIUtils.isHttp(uri)) {
      getGuardedHttpFetcher(uri).fetchStoredSegmentToLocal(uri, downloadTarget);
    } else {
      fetchSegmentToLocal(uri, downloadTarget);
    }
    if (crypterName != null) {
      PinotCrypterFactory.create(crypterName).decrypt(downloadTarget, dest);
    }
  }

  /// Streams a previously approved stored segment URI to the destination directory.
  public static File fetchAndStreamUntarStoredSegmentToLocal(URI uri, File dest, long maxStreamRateInByte,
      AtomicInteger attempts)
      throws Exception {
    if (URIUtils.isHttp(uri)) {
      return getGuardedHttpFetcher(uri)
          .fetchAndStreamUntarStoredSegmentToLocal(uri, dest, maxStreamRateInByte, attempts);
    }
    return fetchAndStreamUntarToLocal(uri, dest, maxStreamRateInByte, attempts);
  }

  private static HttpSegmentFetcher getGuardedHttpFetcher(URI uri) {
    if (uri.getHost() == null || uri.getRawUserInfo() != null) {
      throw new IllegalArgumentException("Invalid HTTP segment source");
    }
    SegmentFetcher fetcher = getSegmentFetcher(uri.getScheme().toLowerCase(Locale.ROOT));
    if (fetcher.getClass() != HttpSegmentFetcher.class && fetcher.getClass() != HttpsSegmentFetcher.class) {
      throw new IllegalArgumentException("Guarded HTTP downloads require a built-in segment fetcher");
    }
    return (HttpSegmentFetcher) fetcher;
  }

  /// Fetches a segment from URI location to local.
  public static void fetchSegmentToLocal(String uri, File dest)
      throws Exception {
    fetchSegmentToLocal(new URI(uri), dest);
  }

  /// Fetches a segment from URI location to local and untar it in a streamed manner.
  /// @param uri URI
  /// @param tempRootDir Tmp dir to download
  /// @param maxStreamRateInByte limit the rate to write download-untar stream to disk, in bytes
  ///                  -1 for no disk write limit, 0 for limit the writing to min(untar, download) rate
  /// @return the untared directory
  /// @throws Exception
  public static File fetchAndStreamUntarToLocal(URI uri, File tempRootDir, long maxStreamRateInByte,
      AtomicInteger attempts)
      throws Exception {
    return getSegmentFetcher(uri.getScheme()).fetchUntarSegmentToLocalStreamed(uri, tempRootDir, maxStreamRateInByte,
        attempts);
  }

  public static File fetchAndStreamUntarToLocal(String uri, File tempRootDir, long maxStreamRateInByte,
      AtomicInteger attempts)
      throws Exception {
    return fetchAndStreamUntarToLocal(new URI(uri), tempRootDir, maxStreamRateInByte, attempts);
  }

  /// Fetches a segment from a URI location to a local file and decrypts it if needed
  /// @param uri remote segment location
  /// @param dest local file
  public static void fetchAndDecryptSegmentToLocal(String uri, File dest, @Nullable String crypterName)
      throws Exception {
    fetchAndDecryptSegmentToLocal(new URI(uri), dest, crypterName, false);
  }

  public static void fetchAndDecryptSegmentToLocal(String segmentName, String scheme, Supplier<List<URI>> uriSupplier,
      File dest, @Nullable String crypterName)
      throws Exception {
    SegmentFetcher segmentFetcher = getSegmentFetcher(scheme);
    if (crypterName == null) {
      segmentFetcher.fetchSegmentToLocal(segmentName, uriSupplier, dest);
    } else {
      // download
      File tempDownloadedFile = new File(dest.getPath() + ENCODED_SUFFIX);
      segmentFetcher.fetchSegmentToLocal(segmentName, uriSupplier, tempDownloadedFile);

      // decrypt
      PinotCrypter crypter = PinotCrypterFactory.create(crypterName);
      crypter.decrypt(tempDownloadedFile, dest);
    }
  }

  /// Fetches a segment from any uri in the given supplier's list, and untars it to local in a streamed manner.
  public static File fetchAndStreamUntarToLocal(String segmentName, String scheme, Supplier<List<URI>> uriSupplier,
      File dest, long maxStreamRateInByte)
      throws Exception {
    return getSegmentFetcher(scheme).fetchUntarSegmentToLocalStreamed(segmentName, uriSupplier, dest,
        maxStreamRateInByte);
  }
}
