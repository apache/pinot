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
package org.apache.pinot.plugin.filesystem;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import java.io.File;
import java.io.FileInputStream;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import javax.annotation.Nullable;
import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.filesystem.BasePinotFS;
import org.apache.pinot.spi.filesystem.FileMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.auth.credentials.AnonymousCredentialsProvider;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.checksums.RequestChecksumCalculation;
import software.amazon.awssdk.core.checksums.ResponseChecksumValidation;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.core.sync.ResponseTransformer;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.LegacyMd5Plugin;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3ClientBuilder;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CommonPrefix;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CompletedMultipartUpload;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.CopyObjectRequest;
import software.amazon.awssdk.services.s3.model.CopyObjectResponse;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.Delete;
import software.amazon.awssdk.services.s3.model.DeleteObjectRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectResponse;
import software.amazon.awssdk.services.s3.model.DeleteObjectsRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectsResponse;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.MetadataDirective;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.ObjectCannedACL;
import software.amazon.awssdk.services.s3.model.ObjectIdentifier;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.S3Object;
import software.amazon.awssdk.services.s3.model.ServerSideEncryption;
import software.amazon.awssdk.services.s3.model.StorageClass;
import software.amazon.awssdk.services.s3.model.UploadPartRequest;
import software.amazon.awssdk.services.s3.model.UploadPartResponse;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.auth.StsAssumeRoleCredentialsProvider;
import software.amazon.awssdk.services.sts.model.AssumeRoleRequest;


/// Implementation of PinotFS for AWS S3 file system
public class S3PinotFS extends BasePinotFS {
  private static final Logger LOGGER = LoggerFactory.getLogger(S3PinotFS.class);

  private static final String DELIMITER = "/";
  public static final String S3_SCHEME = "s3";
  public static final String S3A_SCHEME = "s3a";
  public static final String SCHEME_SEPARATOR = "://";
  public static final int DELETE_BATCH_SIZE = 1000;

  private volatile ClientHolder _clientHolder;
  private S3Config _s3Config;
  private boolean _disableAcl;
  private ServerSideEncryption _serverSideEncryption = null;
  private String _ssekmsKeyId;
  private String _ssekmsEncryptionContext;
  private long _minObjectSizeToUploadInParts;
  private long _multiPartUploadPartSize;
  private @Nullable StorageClass _storageClass;
  private final Object _clientLock = new Object();

  private static void closeQuietly(AutoCloseable closeable, String name) {
    if (closeable != null) {
      try {
        closeable.close();
      } catch (Exception e) {
        LOGGER.warn("Error closing {}", name, e);
      }
    }
  }

  @Override
  public void init(PinotConfiguration config) {
    _s3Config = new S3Config(config);
    initOrRefreshS3Client();
  }

  public void initOrRefreshS3Client() {
    synchronized (_clientLock) {
      ClientHolder freshHolder = createClientHolder();
      ClientHolder oldHolder = _clientHolder;
      _clientHolder = freshHolder;
      if (oldHolder != null) {
        // Retired, not closed outright: requests still in flight on the old
        // client keep their lease and it closes when the last one finishes.
        oldHolder.retire();
      }
    }
  }

  /// Builds a new client (and its STS resources, if any) from the current
  /// config. Callers swap the returned holder in and retire the previous one.
  ClientHolder createClientHolder() {
    Preconditions.checkArgument(StringUtils.isNotEmpty(_s3Config.getRegion()), "Region can't be null or empty");

    _disableAcl = _s3Config.getDisableAcl();
    setServerSideEncryption(_s3Config.getServerSideEncryption(), _s3Config);

    StsClient stsClient = null;
    StsAssumeRoleCredentialsProvider stsCredentialsProvider = null;
    AwsCredentialsProvider awsCredentialsProvider;
    try {
      if (StringUtils.isNotEmpty(_s3Config.getAccessKey()) && StringUtils.isNotEmpty(_s3Config.getSecretKey())) {
        AwsBasicCredentials awsBasicCredentials =
            AwsBasicCredentials.create(_s3Config.getAccessKey(), _s3Config.getSecretKey());
        awsCredentialsProvider = StaticCredentialsProvider.create(awsBasicCredentials);
      } else if (_s3Config.isAnonymousCredentialsProvider()) {
        awsCredentialsProvider = AnonymousCredentialsProvider.create();
      } else {
        awsCredentialsProvider = DefaultCredentialsProvider.builder().build();
      }

      // IAM Role based access
      if (_s3Config.isIamRoleBasedAccess()) {
        AssumeRoleRequest.Builder assumeRoleRequestBuilder =
            AssumeRoleRequest.builder().roleArn(_s3Config.getRoleArn())
                .roleSessionName(_s3Config.getRoleSessionName())
                .durationSeconds(_s3Config.getSessionDurationSeconds());
        AssumeRoleRequest assumeRoleRequest;
        if (StringUtils.isNotEmpty(_s3Config.getExternalId())) {
          assumeRoleRequest = assumeRoleRequestBuilder.externalId(_s3Config.getExternalId()).build();
        } else {
          assumeRoleRequest = assumeRoleRequestBuilder.build();
        }
        stsClient = StsClient.builder().region(Region.of(_s3Config.getRegion()))
            .credentialsProvider(awsCredentialsProvider).build();
        stsCredentialsProvider = StsAssumeRoleCredentialsProvider.builder().stsClient(stsClient)
            .refreshRequest(assumeRoleRequest)
            .asyncCredentialUpdateEnabled(_s3Config.isAsyncSessionUpdateEnabled()).build();
        awsCredentialsProvider = stsCredentialsProvider;
      }

      S3ClientBuilder s3ClientBuilder =
          S3Client.builder().forcePathStyle(true).region(Region.of(_s3Config.getRegion()))
              .credentialsProvider(awsCredentialsProvider)
              .crossRegionAccessEnabled(_s3Config.isCrossRegionAccessEnabled());
      if (StringUtils.isNotEmpty(_s3Config.getEndpoint())) {
        try {
          s3ClientBuilder.endpointOverride(new URI(_s3Config.getEndpoint()));
        } catch (URISyntaxException e) {
          throw new RuntimeException(e);
        }
      }
      if (_s3Config.getHttpClientBuilder() != null) {
        s3ClientBuilder.httpClientBuilder(_s3Config.getHttpClientBuilder());
      }

      if (_s3Config.getStorageClass() != null) {
        _storageClass = StorageClass.fromValue(_s3Config.getStorageClass());
        assert (_storageClass != StorageClass.UNKNOWN_TO_SDK_VERSION);
      }

      if (_s3Config.getRequestChecksumCalculationWhenRequired() == RequestChecksumCalculation.WHEN_REQUIRED) {
        s3ClientBuilder.responseChecksumValidation(ResponseChecksumValidation.WHEN_REQUIRED);
      }
      if (_s3Config.getResponseChecksumValidationWhenRequired() == ResponseChecksumValidation.WHEN_REQUIRED) {
        s3ClientBuilder.requestChecksumCalculation(RequestChecksumCalculation.WHEN_REQUIRED);
      }
      if (_s3Config.useLegacyMd5Plugin()) {
        s3ClientBuilder.addPlugin(LegacyMd5Plugin.create());
      }

      S3Client s3Client = s3ClientBuilder.build();
      setMultiPartUploadConfigs(_s3Config);
      return new ClientHolder(s3Client, stsCredentialsProvider, stsClient);
    } catch (S3Exception e) {
      closeQuietly(stsCredentialsProvider, "STS credentials provider");
      closeQuietly(stsClient, "STS client");
      throw new RuntimeException("Could not initialize S3PinotFS", e);
    }
  }

  /// Refreshes the client only if `staleHolder` is still the current one.
  /// When several threads hit a 401/403 on the same client, the first one
  /// refreshes and the rest find a newer holder already installed, so the
  /// client they are about to retry on is never closed under them.
  ///
  /// @return true if this call performed the refresh
  private boolean refreshIfCurrent(ClientHolder staleHolder) {
    synchronized (_clientLock) {
      if (_clientHolder != staleHolder) {
        return false;
      }
      ClientHolder freshHolder = createClientHolder();
      _clientHolder = freshHolder;
      staleHolder.retire();
      return true;
    }
  }

  /// Leases the current holder. The caller must release it when done; a
  /// retired holder stays open until its last lease is released.
  private ClientHolder acquireCurrentHolder() {
    while (true) {
      ClientHolder holder = _clientHolder;
      if (holder == null) {
        throw new IllegalStateException("S3PinotFS is not initialized");
      }
      if (holder.acquire()) {
        return holder;
      }
      // The holder was retired after we read it; the fresh holder was
      // installed before retiring, so the next read picks it up.
      Thread.yield();
    }
  }

  private <T> T withCurrentClient(Function<S3Client, T> action) {
    ClientHolder holder = acquireCurrentHolder();
    try {
      return action.apply(holder._client);
    } finally {
      holder.release();
    }
  }

  private void installClient(S3Client s3Client) {
    synchronized (_clientLock) {
      ClientHolder oldHolder = _clientHolder;
      _clientHolder = new ClientHolder(s3Client, null, null);
      if (oldHolder != null && oldHolder._client != s3Client) {
        oldHolder.retire();
      }
    }
  }

  /// Masks a sensitive key, showing only the first and last 3 characters, with the middle characters replaced by '\*'.
  /// If the key is null or shorter than or equal to 6 characters, returns "\*\*\*".
  ///
  /// @param key the sensitive key string to mask
  /// @return the masked key string
  private static String maskKey(String key) {
    if (key == null || key.length() <= 6) {
      return "***";
    }
    int maskLength = key.length() - 6;
    StringBuilder sb = new StringBuilder();
    sb.append(key, 0, 3);
    for (int i = 0; i < maskLength; i++) {
      sb.append("*");
    }
    sb.append(key, key.length() - 3, key.length());
    return sb.toString();
  }

  private void logAwsCredentials(String when, S3Client s3Client) {
    AwsCredentials credentials = getAwsCredentials(s3Client);
    if (credentials != null) {
      LOGGER.warn("S3 credentials {} - Access Key: {}", when, maskKey(credentials.accessKeyId()));
      LOGGER.warn("S3 credentials {} - Secret Key: {}", when, maskKey(credentials.secretAccessKey()));
    } else {
      LOGGER.warn("S3 credentials {} - Unable to retrieve AWS credentials (access key & secret key unavailable)", when);
    }
  }

  /// Retrieves the AWS credentials from the current S3 client's credentials provider.
  ///
  /// @return the resolved [AwsCredentials]
  /// @throws IllegalStateException if the S3 client credentials provider is not an [AwsCredentialsProvider]
  public AwsCredentials getAwsCredentials() {
    ClientHolder holder = acquireCurrentHolder();
    try {
      return getAwsCredentials(holder._client);
    } finally {
      holder.release();
    }
  }

  private AwsCredentials getAwsCredentials(S3Client s3Client) {
    if (s3Client.serviceClientConfiguration() == null) {
      return null;
    }
    Object provider = s3Client.serviceClientConfiguration().credentialsProvider();
    if (provider instanceof AwsCredentialsProvider) {
      return ((AwsCredentialsProvider) provider).resolveCredentials();
    } else if (provider == null) {
      return null;
    } else {
      throw new IllegalStateException("S3 client credentialsProvider is not an AwsCredentialsProvider: "
          + provider.getClass().getName());
    }
  }

  /// Executes the given S3 operation on a leased client, retrying once after
  /// refreshing AWS credentials if an [S3Exception] with a 401/403 status
  /// occurs. The refresh only happens if the client that failed is still the
  /// current one; if another thread already refreshed, the retry simply runs
  /// on the newer client.
  ///
  /// @param action the S3 operation to execute on the leased client
  /// @param <T> the type of the result returned by the operation
  /// @return the result of the S3 operation
  /// @throws IOException if the operation fails after credential refresh
  private <T> T retryWithS3CredentialRefresh(Function<S3Client, T> action) throws IOException {
    ClientHolder holder = acquireCurrentHolder();
    try {
      return action.apply(holder._client);
    } catch (S3Exception e) {
      int statusCode = e.statusCode();
      // Only attempt credential refresh and retry for S3Exception with 401/403 status code
      if (statusCode != 401 && statusCode != 403) {
        throw e;
      }
      LOGGER.warn("Caught S3 authentication/authorization exception ({}), "
          + "attempting to refresh credentials and retry", statusCode);
      logAwsCredentials("BEFORE refresh", holder._client);
      boolean refreshed = refreshIfCurrent(holder);
      if (refreshed) {
        ClientHolder freshHolder = _clientHolder;
        if (freshHolder != null) {
          logAwsCredentials("AFTER refresh", freshHolder._client);
        }
      }
    } finally {
      holder.release();
    }
    ClientHolder retryHolder = acquireCurrentHolder();
    try {
      return action.apply(retryHolder._client);
    } catch (Exception retryException) {
      throw new IOException("Unexpected exception during S3 operation after credential refresh", retryException);
    } finally {
      retryHolder.release();
    }
  }

  /// Initialized the S3 client directly with provided client.
  /// This initialization method will not initialize the server side encryption
  /// @param s3Client s3Client to initialize with
  public void init(S3Client s3Client) {
    installClient(s3Client);
    setMultiPartUploadConfigs(-1, -1);
  }

  /// Initialize the S3 client directly with provided client, along with additional server side encryption related
  /// props
  /// @param s3Client s3Client to initialize with
  /// @param serverSideEncryption the server side encryption string e.g. AWS_KMS is the only supported on as of now
  /// @param serverSideEncryptionConfig properties specific to provided server side encryption type
  public void init(S3Client s3Client, String serverSideEncryption, PinotConfiguration serverSideEncryptionConfig) {
    installClient(s3Client);
    _s3Config = new S3Config(serverSideEncryptionConfig);
    setServerSideEncryption(serverSideEncryption, _s3Config);
    setMultiPartUploadConfigs(_s3Config);
    setDisableAcl(_s3Config);
  }

  @VisibleForTesting
  void setStorageClass(@Nullable StorageClass storageClass) {
    _storageClass = storageClass;
  }

  @VisibleForTesting
  @Nullable
  StorageClass getStorageClass() {
    return _storageClass;
  }

  private void setServerSideEncryption(@Nullable String serverSideEncryption, S3Config s3Config) {
    if (serverSideEncryption != null) {
      try {
        _serverSideEncryption = ServerSideEncryption.fromValue(serverSideEncryption);
      } catch (Exception e) {
        throw new UnsupportedOperationException(
            String.format("Unknown value '%s' for S3PinotFS config: 'serverSideEncryption'. Supported values are: %s",
                serverSideEncryption, Arrays.toString(ServerSideEncryption.knownValues().toArray())));
      }
      switch (_serverSideEncryption) {
        case AWS_KMS:
          _ssekmsKeyId = s3Config.getSseKmsKeyId();
          if (_ssekmsKeyId == null) {
            throw new UnsupportedOperationException(
                "Missing required config: 'sseKmsKeyId' when AWS_KMS is used for server side encryption");
          }
          _ssekmsEncryptionContext = s3Config.getSsekmsEncryptionContext();
          break;
        case AES256:
          // Todo: Support AES256.
        default:
          throw new UnsupportedOperationException("Unsupported server side encryption: " + _serverSideEncryption);
      }
    }
  }

  private HeadObjectResponse getS3ObjectMetadata(URI uri) throws IOException {
    URI base = getBase(uri);
    String path = sanitizePath(base.relativize(uri).getPath());
    HeadObjectRequest headObjectRequest = HeadObjectRequest.builder()
        .bucket(uri.getHost())
        .key(path)
        .build();
    return retryWithS3CredentialRefresh(client -> client.headObject(headObjectRequest));
  }

  private boolean isPathTerminatedByDelimiter(URI uri) {
    return uri.getPath().endsWith(DELIMITER);
  }

  private String normalizeToDirectoryPrefix(URI uri)
      throws IOException {
    Preconditions.checkNotNull(uri, "uri is null");
    URI strippedUri = getBase(uri).relativize(uri);
    if (isPathTerminatedByDelimiter(strippedUri)) {
      return sanitizePath(strippedUri.getPath());
    }
    return sanitizePath(strippedUri.getPath() + DELIMITER);
  }

  private URI normalizeToDirectoryUri(URI uri)
      throws IOException {
    if (isPathTerminatedByDelimiter(uri)) {
      return uri;
    }
    try {
      return new URI(uri.getScheme(), uri.getHost(), sanitizePath(uri.getPath() + DELIMITER), null);
    } catch (URISyntaxException e) {
      throw new IOException(e);
    }
  }

  private String sanitizePath(String path) {
    path = path.replaceAll(DELIMITER + "+", DELIMITER);
    if (path.startsWith(DELIMITER) && !path.equals(DELIMITER)) {
      path = path.substring(1);
    }
    return path;
  }

  private URI getBase(URI uri)
      throws IOException {
    try {
      return new URI(uri.getScheme(), uri.getHost(), null, null);
    } catch (URISyntaxException e) {
      throw new IOException(e);
    }
  }

  /// Determines if the file exists at the given path
  /// @param uri file path
  /// @return `true` if the file exists in the path
  ///         `false` otherwise
  private boolean existsFile(URI uri)
      throws IOException {
    try {
      URI base = getBase(uri);
      String path = sanitizePath(base.relativize(uri).getPath());
      HeadObjectRequest headObjectRequest = HeadObjectRequest.builder().bucket(uri.getHost()).key(path).build();

      retryWithS3CredentialRefresh(client -> client.headObject(headObjectRequest));
      return true;
    } catch (NoSuchKeyException e) {
      return false;
    } catch (S3Exception e) {
      throw new IOException(e);
    }
  }

  /// Determines if a path is a directory that is not empty
  /// @param uri The path under the S3 bucket
  /// @return `true` if the path is a non-empty directory,
  ///         `false` otherwise
  private boolean isEmptyDirectory(URI uri)
      throws IOException {
    if (!isDirectory(uri)) {
      return false;
    }
    String prefix = normalizeToDirectoryPrefix(uri);
    boolean isEmpty = true;
    ListObjectsV2Response listObjectsV2Response;
    ListObjectsV2Request.Builder listObjectsV2RequestBuilder = ListObjectsV2Request.builder().bucket(uri.getHost());

    if (!prefix.equals(DELIMITER)) {
      listObjectsV2RequestBuilder = listObjectsV2RequestBuilder.prefix(prefix);
    }

    ListObjectsV2Request listObjectsV2Request = listObjectsV2RequestBuilder.build();
    listObjectsV2Response = retryWithS3CredentialRefresh(client -> client.listObjectsV2(listObjectsV2Request));

    for (S3Object s3Object : listObjectsV2Response.contents()) {
      if (s3Object.key().equals(prefix)) {
        continue;
      } else {
        isEmpty = false;
        break;
      }
    }
    return isEmpty;
  }

  /// Method to copy file from source to destination.
  /// @param srcUri source path
  /// @param dstUri destination path
  /// @return `true` if the copy operation succeeds, i.e., response code is 200
  ///         `false` otherwise
  private boolean copyFile(URI srcUri, URI dstUri)
      throws IOException {
    try {
      String dstPath = sanitizePath(dstUri.getPath());
      CopyObjectRequest copyReq =
          generateCopyObjectRequest(srcUri.getHost(), sanitizePath(srcUri.getPath()), dstUri, dstPath, null);
      CopyObjectResponse copyObjectResponse = retryWithS3CredentialRefresh(client -> client.copyObject(copyReq));
      return copyObjectResponse.sdkHttpResponse().isSuccessful();
    } catch (S3Exception e) {
      throw new IOException(e);
    }
  }

  @Override
  public boolean mkdir(URI uri)
      throws IOException {
    LOGGER.info("mkdir {}", uri);
    try {
      Preconditions.checkNotNull(uri, "uri is null");
      String path = normalizeToDirectoryPrefix(uri);
      // Bucket root directory already exists and cannot be created
      if (path.equals(DELIMITER)) {
        return true;
      }

      PutObjectRequest putObjectRequest = generatePutObjectRequest(uri, path);
      PutObjectResponse putObjectResponse = retryWithS3CredentialRefresh(client ->
          client.putObject(putObjectRequest, RequestBody.fromBytes(new byte[0])));
      return putObjectResponse.sdkHttpResponse().isSuccessful();
    } catch (Throwable t) {
      throw new IOException(t);
    }
  }

  @Override
  public boolean deleteBatch(List<URI> segmentUris, boolean forceDelete)
      throws IOException {
    boolean deletionResult = true;
    String prevBucket = null;
    try {
      List<ObjectIdentifier> objectsToDelete = new ArrayList<>();
      LOGGER.info("Deleting URIs {} force {}", segmentUris, forceDelete);
      // initialize the first bucket
      if (!segmentUris.isEmpty()) {
        prevBucket = segmentUris.get(0).getHost();
      }
      // Iterate through the URIs and delete them
      for (URI segmentUri : segmentUris) {

        if (isDirectory(segmentUri)) {
          if (!forceDelete) {
            Preconditions.checkState(isEmptyDirectory(segmentUri),
                "ForceDelete flag is not set and directory '%s' is not empty", segmentUri);
          }

          // Recursively list files in the directory
          LOGGER.info("Recursively deleting files in directory {}", segmentUri);
          List<URI> filesInDir = listFiles(segmentUri);
          deletionResult &= deleteBatch(filesInDir, forceDelete);
        } else {
          String key = sanitizePath(segmentUri.getPath());
          objectsToDelete.add(ObjectIdentifier.builder().key(key).build());
          String bucket = segmentUri.getHost();

          // If batch reaches max size, process the batch
          if (objectsToDelete.size() >= DELETE_BATCH_SIZE || !bucket.equals(prevBucket)) {
            deletionResult &= processBatch(prevBucket, objectsToDelete);
            objectsToDelete.clear();  // Clear list for the next batch
            prevBucket = bucket;
          }
        }
      }

      // Process remaining files in the last batch
      if (!objectsToDelete.isEmpty()) {
        deletionResult &= processBatch(prevBucket, objectsToDelete);
      }
      return deletionResult;
    } catch (S3Exception e) {
      throw e;
    } catch (Exception e) {
      throw new IOException(e);
    }
  }

  private boolean processBatch(String bucket, List<ObjectIdentifier> objectsToDelete) throws IOException {
    LOGGER.info("Deleting batch of {} objects", objectsToDelete.size());
    DeleteObjectsRequest deleteRequest = DeleteObjectsRequest.builder()
        .bucket(bucket)
        .delete(Delete.builder().objects(objectsToDelete).build())
        .build();

    DeleteObjectsResponse deleteResponse = retryWithS3CredentialRefresh(client -> client.deleteObjects(deleteRequest));
    if (deleteResponse.hasErrors()) {
      LOGGER.info("Failed to delete {} objects", deleteResponse.errors().size());
    }
    return deleteResponse.deleted().size() == objectsToDelete.size();
  }

  private List<URI> listFiles(URI directoryUri)
      throws IOException {
    String[] listedFiles = listFiles(directoryUri, true);
    List<URI> fileUris = new ArrayList<>();
    for (String filePath : listedFiles) {
      fileUris.add(URI.create(filePath));
    }
    LOGGER.info("Files in directory {}: {}", directoryUri, fileUris);
    return fileUris;
  }

  @Override
  public boolean delete(URI segmentUri, boolean forceDelete)
      throws IOException {
    LOGGER.info("Deleting uri {} force {}", segmentUri, forceDelete);
    try {
      if (isDirectory(segmentUri)) {
        if (!forceDelete) {
          Preconditions.checkState(isEmptyDirectory(segmentUri),
              "ForceDelete flag is not set and directory '%s' is not empty", segmentUri);
        }
        String prefix = normalizeToDirectoryPrefix(segmentUri);
        ListObjectsV2Response listObjectsV2Response;
        ListObjectsV2Request.Builder listObjectsV2RequestBuilder =
            ListObjectsV2Request.builder().bucket(segmentUri.getHost());

        if (prefix.equals(DELIMITER)) {
          ListObjectsV2Request listObjectsV2Request = listObjectsV2RequestBuilder.build();
          listObjectsV2Response = retryWithS3CredentialRefresh(client -> client.listObjectsV2(listObjectsV2Request));
        } else {
          ListObjectsV2Request listObjectsV2Request = listObjectsV2RequestBuilder.prefix(prefix).build();
          listObjectsV2Response = retryWithS3CredentialRefresh(client -> client.listObjectsV2(listObjectsV2Request));
        }
        boolean deleteSucceeded = true;
        for (S3Object s3Object : listObjectsV2Response.contents()) {
          DeleteObjectRequest deleteObjectRequest =
              DeleteObjectRequest.builder().bucket(segmentUri.getHost()).key(s3Object.key()).build();
          DeleteObjectResponse deleteObjectResponse = retryWithS3CredentialRefresh(client ->
              client.deleteObject(deleteObjectRequest));

          deleteSucceeded &= deleteObjectResponse.sdkHttpResponse().isSuccessful();
        }
        return deleteSucceeded;
      } else {
        String prefix = sanitizePath(segmentUri.getPath());
        DeleteObjectRequest deleteObjectRequest =
            DeleteObjectRequest.builder().bucket(segmentUri.getHost()).key(prefix).build();

        DeleteObjectResponse deleteObjectResponse = retryWithS3CredentialRefresh(client ->
            client.deleteObject(deleteObjectRequest));

        return deleteObjectResponse.sdkHttpResponse().isSuccessful();
      }
    } catch (NoSuchKeyException e) {
      return false;
    } catch (S3Exception e) {
      throw e;
    } catch (Exception e) {
      throw new IOException(e);
    }
  }

  @Override
  public boolean doMove(URI srcUri, URI dstUri)
      throws IOException {
    if (copyDir(srcUri, dstUri)) {
      return delete(srcUri, true);
    }
    return false;
  }

  @Override
  public boolean copyDir(URI srcUri, URI dstUri)
      throws IOException {
    LOGGER.info("Copying uri {} to uri {}", srcUri, dstUri);
    Preconditions.checkState(exists(srcUri), "Source URI '%s' does not exist", srcUri);
    if (srcUri.equals(dstUri)) {
      return true;
    }
    if (!isDirectory(srcUri)) {
      return copyFile(srcUri, dstUri);
    }
    dstUri = normalizeToDirectoryUri(dstUri);
    Path srcPath = Paths.get(srcUri.getPath());
    try {
      boolean copySucceeded = true;
      for (String filePath : listFiles(srcUri, true)) {
        URI srcFileURI = URI.create(filePath);
        String directoryEntryPrefix = srcFileURI.getPath();
        URI src = new URI(srcUri.getScheme(), srcUri.getHost(), directoryEntryPrefix, null);
        String relativeSrcPath = srcPath.relativize(Paths.get(directoryEntryPrefix)).toString();
        String dstPath = dstUri.resolve(relativeSrcPath).getPath();
        URI dst = new URI(dstUri.getScheme(), dstUri.getHost(), dstPath, null);
        copySucceeded &= copyFile(src, dst);
      }
      return copySucceeded;
    } catch (URISyntaxException e) {
      throw new IOException(e);
    }
  }

  @Override
  public boolean exists(URI fileUri)
      throws IOException {
    try {
      if (isDirectory(fileUri)) {
        return true;
      }
      if (isPathTerminatedByDelimiter(fileUri)) {
        return false;
      }
      return existsFile(fileUri);
    } catch (NoSuchKeyException e) {
      return false;
    }
  }

  @Override
  public long length(URI fileUri)
      throws IOException {
    try {
      Preconditions.checkState(!isPathTerminatedByDelimiter(fileUri), "URI is a directory");
      HeadObjectResponse s3ObjectMetadata = getS3ObjectMetadata(fileUri);
      Preconditions.checkState((s3ObjectMetadata != null), "File '%s' does not exist", fileUri);
      if (s3ObjectMetadata.contentLength() == null) {
        return 0;
      }
      return s3ObjectMetadata.contentLength();
    } catch (Throwable t) {
      throw new IOException(t);
    }
  }

  @Override
  public String[] listFiles(URI fileUri, boolean recursive)
      throws IOException {
    ArrayList<String> builder = new ArrayList<>();
    String scheme = fileUri.getScheme();
    Preconditions.checkArgument(scheme.equals(S3_SCHEME) || scheme.equals(S3A_SCHEME));
    visitFiles(fileUri, recursive, s3Object -> {
      if (!s3Object.key().equals(fileUri.getPath()) && !s3Object.key().endsWith(DELIMITER)) {
        builder.add(scheme + SCHEME_SEPARATOR + fileUri.getHost() + DELIMITER + getNormalizedFileKey(s3Object));
      }
    }, commonPrefix -> {
      builder.add(scheme + SCHEME_SEPARATOR + fileUri.getHost() + DELIMITER + getNormalizedFileKey(commonPrefix));
    });
    String[] listedFiles = builder.toArray(new String[0]);
    LOGGER.info("Listed {} files from URI: {}, is recursive: {}", listedFiles.length, fileUri, recursive);
    return listedFiles;
  }

  @Override
  public List<FileMetadata> listFilesWithMetadata(URI fileUri, boolean recursive)
      throws IOException {
    ArrayList<FileMetadata> listBuilder = new ArrayList<>();
    String scheme = fileUri.getScheme();
    Preconditions.checkArgument(scheme.equals(S3_SCHEME) || scheme.equals(S3A_SCHEME));
    visitFiles(fileUri, recursive, s3Object -> {
      if (!s3Object.key().equals(fileUri.getPath())) {
        FileMetadata.Builder fileBuilder = new FileMetadata.Builder().setFilePath(
                scheme + SCHEME_SEPARATOR + fileUri.getHost() + DELIMITER + getNormalizedFileKey(s3Object))
            .setLastModifiedTime(s3Object.lastModified().toEpochMilli()).setLength(s3Object.size())
            .setIsDirectory(s3Object.key().endsWith(DELIMITER));
        listBuilder.add(fileBuilder.build());
      }
    }, commonPrefix -> {
      FileMetadata.Builder fileBuilder = new FileMetadata.Builder()
          .setFilePath(scheme + SCHEME_SEPARATOR + fileUri.getHost() + DELIMITER + getNormalizedFileKey(commonPrefix))
          .setIsDirectory(true);
      listBuilder.add(fileBuilder.build());
    });
    List<FileMetadata> listedFiles = List.copyOf(listBuilder);
    LOGGER.info("Listed {} files from URI: {}, is recursive: {}", listedFiles.size(), fileUri, recursive);
    return listedFiles;
  }

  @Override
  public List<FileMetadata> listFilesWithMetadata(final URI fileUri, final boolean recursive,
      final Predicate<String> pathFilter, final int maxResults)
      throws IOException {
    if (maxResults <= 0) {
      LOGGER.warn("listFilesWithMetadata called with maxResults={}, returning empty list", maxResults);
      return new ArrayList<>();
    }
    final List<FileMetadata> result = new ArrayList<>();
    final String scheme = fileUri.getScheme();
    Preconditions.checkArgument(scheme.equals(S3_SCHEME) || scheme.equals(S3A_SCHEME));
    try {
      String continuationToken = null;
      boolean isDone = false;
      final String prefix = normalizeToDirectoryPrefix(fileUri);
      while (!isDone && result.size() < maxResults) {
        ListObjectsV2Request.Builder listObjectsV2RequestBuilder =
            ListObjectsV2Request.builder().bucket(fileUri.getHost());
        if (!prefix.equals(DELIMITER)) {
          listObjectsV2RequestBuilder = listObjectsV2RequestBuilder.prefix(prefix);
        }
        if (!recursive) {
          listObjectsV2RequestBuilder = listObjectsV2RequestBuilder.delimiter(DELIMITER);
        }
        if (continuationToken != null) {
          listObjectsV2RequestBuilder.continuationToken(continuationToken);
        }
        final ListObjectsV2Request listObjectsV2Request = listObjectsV2RequestBuilder.build();
        LOGGER.debug("Trying to send ListObjectsV2Request {}", listObjectsV2Request);
        final ListObjectsV2Response listObjectsV2Response = retryWithS3CredentialRefresh(client ->
            client.listObjectsV2(listObjectsV2Request));
        for (final S3Object s3Object : listObjectsV2Response.contents()) {
          if (s3Object.key().equals(fileUri.getPath())) {
            continue;
          }
          final boolean isDirectory = s3Object.key().endsWith(DELIMITER);
          if (isDirectory) {
            continue;
          }
          final String filePath =
              scheme + SCHEME_SEPARATOR + fileUri.getHost() + DELIMITER + getNormalizedFileKey(s3Object);
          if (pathFilter.test(filePath)) {
            result.add(new FileMetadata.Builder()
                .setFilePath(filePath)
                .setLastModifiedTime(s3Object.lastModified().toEpochMilli())
                .setLength(s3Object.size())
                .setIsDirectory(false)
                .build());
            if (result.size() >= maxResults) {
              break;
            }
          }
        }
        isDone = !listObjectsV2Response.isTruncated();
        continuationToken = listObjectsV2Response.nextContinuationToken();
      }
    } catch (Throwable t) {
      throw new IOException(t);
    }
    LOGGER.info("Listed {} files (max: {}) from URI: {}, is recursive: {}",
        result.size(), maxResults, fileUri, recursive);
    return result;
  }

  private static String getNormalizedFileKey(S3Object s3Object) {
    String fileKey = s3Object.key();
    if (fileKey.startsWith(DELIMITER)) {
      fileKey = fileKey.substring(1);
    }
    return fileKey;
  }

  private static String getNormalizedFileKey(CommonPrefix commonPrefix) {
    String prefix = commonPrefix.prefix();
    return prefix.substring(0, prefix.length() - 1);
  }

  private void visitFiles(URI fileUri, boolean recursive, Consumer<S3Object> objectVisitor,
      // S3 has a concept of CommonPrefixes which act like subdirectories:
      // https://docs.aws.amazon.com/AmazonS3/latest/API/API_CommonPrefix.html
      @Nullable Consumer<CommonPrefix> commonPrefixVisitor)
      throws IOException {
    try {
      String continuationToken = null;
      boolean isDone = false;
      String prefix = normalizeToDirectoryPrefix(fileUri);
      while (!isDone) {
        ListObjectsV2Request.Builder listObjectsV2RequestBuilder =
            ListObjectsV2Request.builder().bucket(fileUri.getHost());
        if (!prefix.equals(DELIMITER)) {
          listObjectsV2RequestBuilder = listObjectsV2RequestBuilder.prefix(prefix);
        }
        if (!recursive) {
          listObjectsV2RequestBuilder = listObjectsV2RequestBuilder.delimiter(DELIMITER);
        }
        if (continuationToken != null) {
          listObjectsV2RequestBuilder.continuationToken(continuationToken);
        }
        ListObjectsV2Request listObjectsV2Request = listObjectsV2RequestBuilder.build();
        LOGGER.debug("Trying to send ListObjectsV2Request {}", listObjectsV2Request);
        ListObjectsV2Response listObjectsV2Response = retryWithS3CredentialRefresh(client ->
            client.listObjectsV2(listObjectsV2Request));
        LOGGER.debug("Getting ListObjectsV2Response: {}", listObjectsV2Response);
        List<S3Object> filesReturned = listObjectsV2Response.contents();
        filesReturned.forEach(objectVisitor);
        if (!recursive && listObjectsV2Response.hasCommonPrefixes() && commonPrefixVisitor != null) {
          List<CommonPrefix> dirsReturned = listObjectsV2Response.commonPrefixes();
          dirsReturned.forEach(commonPrefixVisitor);
        }
        isDone = !listObjectsV2Response.isTruncated();
        continuationToken = listObjectsV2Response.nextContinuationToken();
      }
    } catch (Throwable t) {
      throw new IOException(t);
    }
  }

  @Override
  public void copyToLocalFile(URI srcUri, File dstFile)
      throws IOException {
    LOGGER.info("Copy {} to local {}", srcUri, dstFile.getAbsolutePath());
    URI base = getBase(srcUri);
    FileUtils.forceMkdir(dstFile.getParentFile());
    String prefix = sanitizePath(base.relativize(srcUri).getPath());
    GetObjectRequest getObjectRequest = GetObjectRequest.builder().bucket(srcUri.getHost()).key(prefix).build();

    retryWithS3CredentialRefresh(client ->
        client.getObject(getObjectRequest, ResponseTransformer.toFile(dstFile)));
  }

  @Override
  public void copyFromLocalFile(File srcFile, URI dstUri)
      throws Exception {
    if (_minObjectSizeToUploadInParts > 0 && srcFile.length() > _minObjectSizeToUploadInParts) {
      LOGGER.info("Copy {} from local to {} in parts", srcFile.getAbsolutePath(), dstUri);
      uploadFileInParts(srcFile, dstUri);
    } else {
      LOGGER.info("Copy {} from local to {}", srcFile.getAbsolutePath(), dstUri);
      String prefix = sanitizePath(getBase(dstUri).relativize(dstUri).getPath());
      PutObjectRequest putObjectRequest = generatePutObjectRequest(dstUri, prefix);
      retryWithS3CredentialRefresh(client -> client.putObject(putObjectRequest, srcFile.toPath()));
    }
  }

  private void uploadFileInParts(File srcFile, URI dstUri)
      throws Exception {
    String bucket = dstUri.getHost();
    String prefix = sanitizePath(getBase(dstUri).relativize(dstUri).getPath());
    CreateMultipartUploadRequest.Builder createMultipartUploadRequestBuilder = CreateMultipartUploadRequest.builder();
    createMultipartUploadRequestBuilder.bucket(bucket).key(prefix);
    if (_storageClass != null) {
      createMultipartUploadRequestBuilder.storageClass(_storageClass);
    }
    CreateMultipartUploadResponse multipartUpload = retryWithS3CredentialRefresh(client ->
        client.createMultipartUpload(createMultipartUploadRequestBuilder.build()));
    String uploadId = multipartUpload.uploadId();
    // Upload parts sequentially to overcome the 5GB limit of a single PutObject call.
    // TODO: parts can be uploaded in parallel for higher throughput, given a thread pool.
    try (FileInputStream inputStream = FileUtils.openInputStream(srcFile)) {
      long totalUploaded = 0;
      long fileSize = srcFile.length();
      // The part number must start from 1 and no more than the max part num allowed, 10000 by default.
      // The default configs can upload a single file of 1TB, so the if-branch should rarely happen.
      int partNum = 1;
      long partSizeToUse = _multiPartUploadPartSize;
      if (partSizeToUse * S3Config.MULTI_PART_UPLOAD_MAX_PART_NUM < fileSize) {
        partSizeToUse =
            (fileSize + S3Config.MULTI_PART_UPLOAD_MAX_PART_NUM - 1) / S3Config.MULTI_PART_UPLOAD_MAX_PART_NUM;
        LOGGER.info("Increased part size from {} to {} for large file size {} due to max allowed uploads {}",
            _multiPartUploadPartSize, partSizeToUse, fileSize, S3Config.MULTI_PART_UPLOAD_MAX_PART_NUM);
      }
      List<CompletedPart> parts = new ArrayList<>();
      while (totalUploaded < srcFile.length()) {
        long nextPartSize = Math.min(partSizeToUse, fileSize - totalUploaded);
        UploadPartResponse uploadPartResponse = withCurrentClient(client -> client.uploadPart(
            UploadPartRequest.builder().bucket(bucket).key(prefix).uploadId(uploadId).partNumber(partNum).build(),
            RequestBody.fromInputStream(inputStream, nextPartSize)));
        parts.add(CompletedPart.builder().partNumber(partNum).eTag(uploadPartResponse.eTag()).build());
        totalUploaded += nextPartSize;
        LOGGER.debug("Uploaded part {} of size {}, with total uploaded {} and file size {}", partNum, nextPartSize,
            totalUploaded, fileSize);
        // set counters to upload the next part.
        partNum++;
      }
      // complete the multipart upload
      retryWithS3CredentialRefresh(client -> client.completeMultipartUpload(
          CompleteMultipartUploadRequest.builder().uploadId(uploadId).bucket(bucket).key(prefix)
              .multipartUpload(CompletedMultipartUpload.builder().parts(parts).build()).build()));
    } catch (Exception e) {
      LOGGER.error("Failed to upload file {} to {} in parts. Abort upload request: {}", srcFile, dstUri, uploadId, e);
      withCurrentClient(client -> client.abortMultipartUpload(
          AbortMultipartUploadRequest.builder().uploadId(uploadId).bucket(bucket).key(prefix).build()));
      throw e;
    }
  }

  private void setMultiPartUploadConfigs(S3Config s3Config) {
    setMultiPartUploadConfigs(s3Config.getMinObjectSizeForMultiPartUpload(), s3Config.getMultiPartUploadPartSize());
  }

  private void setDisableAcl(S3Config s3Config) {
    _disableAcl = s3Config.getDisableAcl();
  }

  @VisibleForTesting
  void setMultiPartUploadConfigs(long minObjectSizeToUploadInParts, long multiPartUploadPartSize) {
    _minObjectSizeToUploadInParts = minObjectSizeToUploadInParts;
    _multiPartUploadPartSize = multiPartUploadPartSize;
  }

  @Override
  public boolean isDirectory(URI uri)
      throws IOException {
    try {
      String prefix = normalizeToDirectoryPrefix(uri);
      if (prefix.equals(DELIMITER)) {
        return true;
      }

      ListObjectsV2Request listObjectsV2Request =
          ListObjectsV2Request.builder().bucket(uri.getHost()).prefix(prefix).maxKeys(2).build();
      ListObjectsV2Response listObjectsV2Response = retryWithS3CredentialRefresh(client ->
          client.listObjectsV2(listObjectsV2Request));
      return listObjectsV2Response.hasContents();
    } catch (NoSuchKeyException e) {
      LOGGER.error("Could not get directory entry for {}", uri);
      return false;
    }
  }

  @Override
  public long lastModified(URI uri)
      throws IOException {
    return getS3ObjectMetadata(uri).lastModified().toEpochMilli();
  }

  @Override
  public boolean touch(URI uri)
      throws IOException {
    try {
      HeadObjectResponse s3ObjectMetadata = getS3ObjectMetadata(uri);

      String path = sanitizePath(uri.getPath());
      CopyObjectRequest request = generateCopyObjectRequest(uri.getHost(), path, uri, path,
          Map.of("lastModified", String.valueOf(System.currentTimeMillis())));
      retryWithS3CredentialRefresh(client -> client.copyObject(request));
      long newUpdateTime = getS3ObjectMetadata(uri).lastModified().toEpochMilli();
      return newUpdateTime > s3ObjectMetadata.lastModified().toEpochMilli();
    } catch (NoSuchKeyException e) {
      String path = sanitizePath(uri.getPath());
      PutObjectRequest putObjectRequest = generatePutObjectRequest(uri, path);
      retryWithS3CredentialRefresh(client -> client.putObject(putObjectRequest, RequestBody.fromBytes(new byte[0])));
      return true;
    } catch (S3Exception e) {
      throw new IOException(e);
    }
  }

  private PutObjectRequest generatePutObjectRequest(URI uri, String path) {
    PutObjectRequest.Builder putReqBuilder = PutObjectRequest.builder().bucket(uri.getHost()).key(path);

    if (!_disableAcl) {
      putReqBuilder.acl(ObjectCannedACL.BUCKET_OWNER_FULL_CONTROL);
    }

    if (_serverSideEncryption != null) {
      putReqBuilder.serverSideEncryption(_serverSideEncryption).ssekmsKeyId(_ssekmsKeyId);
      if (_ssekmsEncryptionContext != null) {
        putReqBuilder.ssekmsEncryptionContext(_ssekmsEncryptionContext);
      }
    }

    if (_storageClass != null) {
      putReqBuilder.storageClass(_storageClass);
    }

    return putReqBuilder.build();
  }

  private CopyObjectRequest generateCopyObjectRequest(String sourceBucket, String sourceKey, URI dest, String path,
      Map<String, String> metadata) {
    CopyObjectRequest.Builder copyReqBuilder =
        CopyObjectRequest.builder().sourceBucket(sourceBucket).sourceKey(sourceKey)
            .destinationBucket(dest.getHost()).destinationKey(path);
    if (_storageClass != null) {
      copyReqBuilder.storageClass(_storageClass);
    }
    if (metadata != null) {
      copyReqBuilder.metadata(metadata).metadataDirective(MetadataDirective.REPLACE);
    }
    if (!_disableAcl) {
      copyReqBuilder.acl(ObjectCannedACL.BUCKET_OWNER_FULL_CONTROL);
    }
    if (_serverSideEncryption != null) {
      copyReqBuilder.serverSideEncryption(_serverSideEncryption).ssekmsKeyId(_ssekmsKeyId);
      if (_ssekmsEncryptionContext != null) {
        copyReqBuilder.ssekmsEncryptionContext(_ssekmsEncryptionContext);
      }
    }
    return copyReqBuilder.build();
  }

  @Override
  public InputStream open(URI uri)
      throws IOException {
    String path = sanitizePath(uri.getPath());
    GetObjectRequest getObjectRequest = GetObjectRequest.builder().bucket(uri.getHost()).key(path).build();

    ClientHolder holder = acquireCurrentHolder();
    try {
      // The stream outlives this call, so the lease transfers to it and the
      // client is only closed after the stream is closed.
      return new LeasedInputStream(holder._client.getObject(getObjectRequest), holder);
    } catch (S3Exception e) {
      int statusCode = e.statusCode();
      if (statusCode != 401 && statusCode != 403) {
        holder.release();
        throw e;
      }
      LOGGER.warn("Caught S3 authentication/authorization exception ({}) while opening {}, "
          + "attempting to refresh credentials and retry", statusCode, uri);
      refreshIfCurrent(holder);
      holder.release();
    }
    ClientHolder retryHolder = acquireCurrentHolder();
    try {
      return new LeasedInputStream(retryHolder._client.getObject(getObjectRequest), retryHolder);
    } catch (Exception retryException) {
      retryHolder.release();
      throw new IOException("Unexpected exception during S3 operation after credential refresh", retryException);
    }
  }

  @Override
  public void close()
      throws IOException {
    ClientHolder holder;
    synchronized (_clientLock) {
      holder = _clientHolder;
      _clientHolder = null;
    }
    if (holder != null) {
      // In-flight requests and open streams keep their lease; the client
      // closes when the last one finishes.
      holder.retire();
    }
    super.close();
  }

  /// A client generation plus the STS resources that back it. Requests lease
  /// the holder while they run; retiring a holder (on refresh or close) only
  /// prevents new leases, and the underlying client is closed once the last
  /// outstanding lease is released. This keeps a credential refresh from
  /// closing a client that concurrent requests or open streams still use.
  static final class ClientHolder {
    final S3Client _client;
    private final StsAssumeRoleCredentialsProvider _stsCredentialsProvider;
    private final StsClient _stsClient;
    private int _leases;
    private boolean _retired;
    private boolean _closed;

    ClientHolder(S3Client client, @Nullable StsAssumeRoleCredentialsProvider stsCredentialsProvider,
        @Nullable StsClient stsClient) {
      _client = client;
      _stsCredentialsProvider = stsCredentialsProvider;
      _stsClient = stsClient;
    }

    synchronized boolean acquire() {
      if (_retired) {
        return false;
      }
      _leases++;
      return true;
    }

    void release() {
      boolean shouldClose;
      synchronized (this) {
        _leases--;
        shouldClose = markClosedIfDrainedLocked();
      }
      if (shouldClose) {
        closeResources();
      }
    }

    void retire() {
      boolean shouldClose;
      synchronized (this) {
        _retired = true;
        shouldClose = markClosedIfDrainedLocked();
      }
      if (shouldClose) {
        closeResources();
      }
    }

    private boolean markClosedIfDrainedLocked() {
      if (_retired && _leases == 0 && !_closed) {
        _closed = true;
        return true;
      }
      return false;
    }

    private void closeResources() {
      // Order: provider, then STS client, then S3 client.
      closeQuietly(_stsCredentialsProvider, "STS credentials provider");
      closeQuietly(_stsClient, "STS client");
      closeQuietly(_client, "S3 client");
    }
  }

  /// An [InputStream] that holds a [ClientHolder] lease until it is closed,
  /// so refreshing credentials cannot close the client under an open stream.
  private static final class LeasedInputStream extends FilterInputStream {
    private final ClientHolder _holder;
    private boolean _closed;

    LeasedInputStream(InputStream in, ClientHolder holder) {
      super(in);
      _holder = holder;
    }

    @Override
    public void close()
        throws IOException {
      synchronized (this) {
        if (_closed) {
          return;
        }
        _closed = true;
      }
      try {
        super.close();
      } finally {
        _holder.release();
      }
    }
  }

}
