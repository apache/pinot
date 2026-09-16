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
package org.apache.pinot.common.utils;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.util.concurrent.RateLimiter;
import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.File;
import java.io.FileDescriptor;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;
import javax.annotation.Nullable;
import org.apache.commons.compress.archivers.ArchiveEntry;
import org.apache.commons.compress.archivers.ArchiveInputStream;
import org.apache.commons.compress.archivers.ArchiveOutputStream;
import org.apache.commons.compress.archivers.tar.TarArchiveEntry;
import org.apache.commons.compress.archivers.tar.TarArchiveInputStream;
import org.apache.commons.compress.archivers.tar.TarArchiveOutputStream;
import org.apache.commons.compress.archivers.tar.TarConstants;
import org.apache.commons.compress.compressors.CompressorException;
import org.apache.commons.compress.compressors.CompressorStreamFactory;
import org.apache.commons.io.IOUtils;
import org.apache.commons.io.input.BoundedInputStream;
import org.apache.commons.lang3.StringUtils;
import org.apache.pinot.common.compression.Lz4CompressorStreamProvider;


/// Utility class to compress/de-compress tar files compressed using various compressors.
public class TarCompressionUtils {
  public static final long NO_DISK_WRITE_RATE_LIMIT = -1;
  /* Don't limit write rate to disk. The OS will buffer multiple writes and can write up to several GBs
   * at a time, which saturates disk bandwidth.
   */
  public static final long SYNC_DISK_WRITE_WITH_UPSTREAM_RATE = 0;
  /* Match the upstream rate, but will do a file sync for each write of DEFAULT_BUFFER_SIZE
   * to flush the buffer to disk. This avoids saturating disk I/O bandwidth.
   */
  private static final int DEFAULT_BUFFER_SIZE = 4 * 1024 * 1024;
  /* 4MB is large enough, page aligned, and multiple of SSD block size for efficient write:
   * Common page sizes are 2K, 4K, 8K, or 16K, with 128 to 256 pages per block.
   * Block size therefore typically varies between 256KB and 4MB.
   * https://codecapsule.com/2014/02/12
   * /coding-for-ssds-part-6-a-summary-what-every-programmer-should-know-about-solid-state-drives/
   *
   * It is also sufficient for HDDs
   */

  private TarCompressionUtils() {
  }

  /// This generic compressed tar file extension does not bind to a particular compressor. Decompression determines the
  /// appropriate compressor at run-time based on the file's magic number irrespective of the file extension.
  /// Compression uses the default compressor automatically if this generic extension is used.
  public static final String TAR_COMPRESSED_FILE_EXTENSION = ".tar.compressed";
  public static final String TAR_GZ_FILE_EXTENSION = ".tar.gz";
  public static final String TAR_LZ4_FILE_EXTENSION = ".tar.lz4";
  public static final String TAR_ZST_FILE_EXTENSION = ".tar.zst";
  public static final Map<String, String> COMPRESSOR_NAME_BY_FILE_EXTENSIONS =
      Map.of(TAR_GZ_FILE_EXTENSION, CompressorStreamFactory.GZIP, TAR_LZ4_FILE_EXTENSION,
          Lz4CompressorStreamProvider.LZ4_FAST, TAR_ZST_FILE_EXTENSION, CompressorStreamFactory.ZSTANDARD);
  private static final CompressorStreamFactory COMPRESSOR_STREAM_FACTORY = CompressorStreamFactory.getSingleton();
  private static final char ENTRY_NAME_SEPARATOR = '/';
  private static String _defaultCompressorName = CompressorStreamFactory.GZIP;

  public static void setDefaultCompressor(String compressorName) {
    if (COMPRESSOR_NAME_BY_FILE_EXTENSIONS.containsKey(compressorName)) {
      _defaultCompressorName = compressorName;
    }
  }

  /// Creates a compressed tar file from the input file/directory to the output file. The output file must have
  /// a supported compressed tar file extension as the file extension such as ".tar.gz" or ".tar.zst"
  public static void createCompressedTarFile(File inputFile, File outputFile)
      throws IOException {
    createCompressedTarFile(new File[]{inputFile}, outputFile);
  }

  /// Creates a compressed tar file from a list of input file/directories to the output file. The output file must have
  /// a supported file extension such as "tar.gz" or "tar.zst"
  public static void createCompressedTarFile(File[] inputFiles, File outputFile)
      throws IOException {
    createCompressedTarFile(inputFiles, outputFile, file -> true);
  }

  /// Creates a compressed tar file while excluding files rejected by the predicate. Directory entries are retained
  /// only when accepted, and their children are filtered recursively.
  public static void createFilteredCompressedTarFile(File inputFile, File outputFile, Predicate<File> includeFile)
      throws IOException {
    createCompressedTarFile(new File[]{inputFile}, outputFile, includeFile);
  }

  private static void createCompressedTarFile(File[] inputFiles, File outputFile, Predicate<File> includeFile)
      throws IOException {
    if (outputFile.getName().endsWith(TAR_COMPRESSED_FILE_EXTENSION)) {
      createCompressedTarFile(inputFiles, outputFile, _defaultCompressorName, includeFile);
    } else {
      String compressorName = null;
      for (String supportedCompressorExtension : COMPRESSOR_NAME_BY_FILE_EXTENSIONS.keySet()) {
        if (outputFile.getName().endsWith(supportedCompressorExtension)) {
          compressorName = COMPRESSOR_NAME_BY_FILE_EXTENSIONS.get(supportedCompressorExtension);
          createCompressedTarFile(inputFiles, outputFile, compressorName, includeFile);
          return;
        }
      }
      Preconditions.checkState(null != compressorName,
          "Output file: %s does not have a supported compressed tar file extension", outputFile);
    }
  }

  public static void createCompressedTarFile(File inputFile, File outputFile, String compressorName)
      throws IOException {
    createCompressedTarFile(new File[]{inputFile}, outputFile, compressorName);
  }

  public static void createCompressedTarFile(File[] inputFiles, File outputFile, String compressorName)
      throws IOException {
    createCompressedTarFile(inputFiles, outputFile, compressorName, file -> true);
  }

  private static void createCompressedTarFile(File[] inputFiles, File outputFile, String compressorName,
      Predicate<File> includeFile)
      throws IOException {
    try (OutputStream fileOut = Files.newOutputStream(outputFile.toPath());
        BufferedOutputStream bufferedOut = new BufferedOutputStream(fileOut);
        OutputStream compressorOut =
            COMPRESSOR_STREAM_FACTORY.createCompressorOutputStream(compressorName, bufferedOut);
        TarArchiveOutputStream tarOut = new TarArchiveOutputStream(compressorOut)) {
      tarOut.setBigNumberMode(TarArchiveOutputStream.BIGNUMBER_STAR);
      tarOut.setLongFileMode(TarArchiveOutputStream.LONGFILE_GNU);

      for (File inputFile : inputFiles) {
        addFileToCompressedTar(tarOut, inputFile, "", includeFile);
      }
    } catch (CompressorException e) {
      throw new IOException(e);
    }
  }

  /// Helper method to write a file into the compressed tar file output stream. The base entry name is the relative
  /// path of the file to the root directory.
  private static void addFileToCompressedTar(ArchiveOutputStream tarOut, File file, String baseEntryName,
      Predicate<File> includeFile)
      throws IOException {
    if (!includeFile.test(file)) {
      return;
    }
    String entryName = baseEntryName + file.getName();
    TarArchiveEntry entry = new TarArchiveEntry(file, entryName);
    tarOut.putArchiveEntry(entry);
    if (file.isFile()) {
      try (InputStream in = Files.newInputStream(file.toPath())) {
        IOUtils.copy(in, tarOut);
      }
      tarOut.closeArchiveEntry();
    } else {
      tarOut.closeArchiveEntry();

      File[] children = file.listFiles();
      assert children != null;
      String baseEntryNameForChildren = entryName + ENTRY_NAME_SEPARATOR;
      for (File child : children) {
        addFileToCompressedTar(tarOut, child, baseEntryNameForChildren, includeFile);
      }
    }
  }

  /// Un-tars a compressed tar file into a directory, returns all the untarred files/directories.
  ///
  /// For security reason, the untarred files must reside in the output directory.
  public static List<File> untar(File inputFile, File outputDir)
      throws IOException {
    return untar(inputFile, outputDir, null);
  }

  /// Un-tars a compressed tar file with an optional budget for entry paths.
  public static List<File> untar(File inputFile, File outputDir, @Nullable ArchivePathBudget pathBudget)
      throws IOException {
    try (InputStream fileIn = Files.newInputStream(inputFile.toPath())) {
      return untar(fileIn, outputDir, NO_DISK_WRITE_RATE_LIMIT, -1, -1, pathBudget, false);
    }
  }

  /// Extracts a compressed TAR with positive limits on decompressed bytes and file/directory entries.
  /// The byte limit applies to both the TAR stream and the total size of the extracted files.
  public static List<File> untarWithLimits(File inputFile, File outputDir, long maxExpandedBytes, int maxEntries)
      throws IOException {
    return untarWithLimits(inputFile, outputDir, maxExpandedBytes, maxEntries, null);
  }

  /// Extracts a compressed TAR with byte and entry limits and an optional shared path budget.
  public static List<File> untarWithLimits(File inputFile, File outputDir, long maxExpandedBytes, int maxEntries,
      @Nullable ArchivePathBudget pathBudget)
      throws IOException {
    Preconditions.checkArgument(maxExpandedBytes > 0, "Archive byte limit must be positive");
    Preconditions.checkArgument(maxEntries > 0, "Archive entry limit must be positive");
    try (InputStream fileIn = Files.newInputStream(inputFile.toPath())) {
      return untar(fileIn, outputDir, NO_DISK_WRITE_RATE_LIMIT, maxExpandedBytes, maxEntries, pathBudget, false);
    }
  }

  /// Un-tars a compressed segment file and synchronizes each extracted file before returning.
  ///
  /// Use this only when the extracted files will immediately be installed as a durable local segment. Ordinary
  /// extraction should use [#untar(File, File)] to avoid a storage sync for every archive entry.
  public static List<File> untarDurably(File inputFile, File outputDir)
      throws IOException {
    try (InputStream fileIn = Files.newInputStream(inputFile.toPath())) {
      return untar(fileIn, outputDir, NO_DISK_WRITE_RATE_LIMIT, -1, -1, null, true);
    }
  }

  /// Un-tars a compressed segment stream and synchronizes each extracted file before returning.
  ///
  /// Use this only when the extracted files will immediately be installed as a durable local segment. Ordinary
  /// extraction should use [#untarWithRateLimiter(InputStream, File, long)] to avoid a storage sync for every archive
  /// entry.
  public static List<File> untarDurably(InputStream inputStream, File outputDir, long maxStreamRateInByte)
      throws IOException {
    return untar(inputStream, outputDir, maxStreamRateInByte, -1, -1, null, true);
  }

  /// Un-tars an inputstream of a compressed tar file into a directory, returns all the untarred files/directories.
  ///
  /// For security reason, the untarred files must reside in the output directory.
  public static List<File> untar(InputStream inputStream, File outputDir)
      throws IOException {
    return untarWithRateLimiter(inputStream, outputDir, NO_DISK_WRITE_RATE_LIMIT);
  }

  /// Un-tars an inputstream of a compressed tar file into a directory, returns all the untarred files/directories.
  /// RateLimit limits the untar rate
  ///
  /// For security reason, the untarred files must reside in the output directory.
  public static List<File> untarWithRateLimiter(InputStream inputStream, File outputDir, long maxStreamRateInByte)
      throws IOException {
    return untar(inputStream, outputDir, maxStreamRateInByte, -1, -1, null, false);
  }

  private static List<File> untar(InputStream inputStream, File outputDir, long maxStreamRateInByte,
      long maxExpandedBytes, int maxEntries, @Nullable ArchivePathBudget pathBudget, boolean syncExtractedFiles)
      throws IOException {
    String outputDirCanonicalPath = outputDir.getCanonicalPath();
    // Prevent partial path traversal
    if (!outputDirCanonicalPath.endsWith(File.separator)) {
      outputDirCanonicalPath += File.separator;
    }
    List<File> untarredFiles = new ArrayList<>();
    long remainingFileBytes = maxExpandedBytes;
    try (InputStream bufferedIn = new BufferedInputStream(inputStream);
        InputStream compressorIn = COMPRESSOR_STREAM_FACTORY.createCompressorInputStream(bufferedIn);
        TarArchiveInputStream tarIn = newTarInputStream(compressorIn, maxExpandedBytes, pathBudget)) {
      TarArchiveEntry entry;
      while ((entry = tarIn.getNextEntry()) != null) {
        if (maxEntries > 0 && untarredFiles.size() == maxEntries) {
          throw new ArchiveExtractionLimitException("Archive exceeds the entry limit");
        }
        if (maxExpandedBytes > 0) {
          // The logical size can exceed the TAR stream size for sparse files.
          long fileBytes = entry.getRealSize();
          if (fileBytes < 0) {
            throw new IOException("Invalid archive entry size");
          }
          if (fileBytes > remainingFileBytes) {
            throw new ArchiveExtractionLimitException("Archive exceeds the expanded byte limit");
          }
          remainingFileBytes -= fileBytes;
        }
        String entryName = entry.getName();
        if (pathBudget != null) {
          pathBudget.charge(entryName);
        }
        String[] parts = StringUtils.split(entryName, ENTRY_NAME_SEPARATOR);
        File outputFile = outputDir;
        for (String part : parts) {
          outputFile = new File(outputFile, part);
        }
        if (entry.isDirectory()) {
          if (!outputFile.getCanonicalPath().startsWith(outputDirCanonicalPath)) {
            throw new IOException(
                String.format("Trying to create directory: %s outside of the output directory: %s", outputFile,
                    outputDir));
          }
          if (!outputFile.isDirectory() && !outputFile.mkdirs()) {
            throw new IOException(String.format("Failed to create directory: %s", outputFile));
          }
        } else {
          File parentFile = outputFile.getParentFile();
          String parentFileCanonicalPath = parentFile.getCanonicalPath();

          // Ensure parentFile's canonical path is separator terminated, since outputDirCanonicalPath is.
          if (!parentFileCanonicalPath.endsWith(File.separator)) {
            parentFileCanonicalPath += File.separator;
          }
          if (!parentFileCanonicalPath.startsWith(outputDirCanonicalPath)) {
            throw new IOException(
                String.format("Trying to create directory: %s outside of the output directory: %s", parentFile,
                    outputDir));
          }
          if (!parentFile.isDirectory() && !parentFile.mkdirs()) {
            throw new IOException(String.format("Failed to create directory: %s", parentFile));
          }
          try (FileOutputStream out = new FileOutputStream(outputFile.toPath().toString())) {
            if (maxStreamRateInByte != NO_DISK_WRITE_RATE_LIMIT) {
              copyWithRateLimiter(tarIn, out, maxStreamRateInByte);
            } else {
              OutputStream bufferedOut = new BufferedOutputStream(out);
              IOUtils.copy(tarIn, bufferedOut);
              bufferedOut.flush();
            }
            if (syncExtractedFiles) {
              try {
                out.getFD().sync();
              } catch (IOException e) {
                throw new IOException("Failed to fsync extracted file: " + outputFile, e);
              }
            }
          }
        }
        untarredFiles.add(outputFile);
      }
    } catch (CompressorException e) {
      throw new IOException(e);
    }
    return untarredFiles;
  }

  private static TarArchiveInputStream newTarInputStream(InputStream inputStream, long maxExpandedBytes,
      @Nullable ArchivePathBudget pathBudget)
      throws IOException {
    InputStream tarStream = inputStream;
    if (maxExpandedBytes > 0) {
      tarStream = BoundedInputStream.builder().setInputStream(inputStream).setMaxCount(maxExpandedBytes)
          .setPropagateClose(false).setOnMaxCount((max, count) -> {
            // A read at the limit can be the TAR reader checking for the end of the stream.
            if (inputStream.read() != -1) {
              throw new ArchiveExtractionLimitException("Archive exceeds the expanded byte limit");
            }
          }).get();
    }
    return pathBudget == null ? new TarArchiveInputStream(tarStream)
        : new PathBudgetTarInputStream(tarStream, pathBudget);
  }

  /// The archive exceeded a byte, entry, or path limit supplied by its caller.
  public static class ArchiveExtractionLimitException extends IOException {
    private static final long serialVersionUID = 1L;

    private ArchiveExtractionLimitException(String message) {
      super(message);
    }
  }

  /// Enforces the path budget on extension headers that Commons Compress handles inside getNextEntry().
  /// Like the underlying TAR reader, this stream is not thread-safe.
  private static final class PathBudgetTarInputStream extends TarArchiveInputStream {
    private final BufferedInputStream _input;
    private final ArchivePathBudget _budget;
    private int _entryReadDepth;
    private TarArchiveEntry _checkedEntry;

    private PathBudgetTarInputStream(InputStream inputStream, ArchivePathBudget budget) {
      this(new BufferedInputStream(inputStream), budget);
    }

    private PathBudgetTarInputStream(BufferedInputStream inputStream, ArchivePathBudget budget) {
      super(inputStream);
      _input = inputStream;
      _budget = budget;
    }

    @Override
    public TarArchiveEntry getNextEntry()
        throws IOException {
      // Commons Compress re-enters getNextEntry() while processing extension records.
      _budget.checkExtendedHeaderDepth(_entryReadDepth);
      if (_entryReadDepth > 0) {
        chargeCurrentEntry();
      }
      _entryReadDepth++;
      try {
        return super.getNextEntry();
      } finally {
        _entryReadDepth--;
      }
    }

    @Override
    public int read(byte[] buffer, int offset, int length)
        throws IOException {
      chargeCurrentEntry();
      return super.read(buffer, offset, length);
    }

    @Override
    protected byte[] readRecord()
        throws IOException {
      byte[] record = super.readRecord();
      // Commons Compress also calls readRecord() during its EOF lookahead.
      if (record != null && !isAtEOF()) {
        byte entryType = record[TarConstants.LF_OFFSET];
        if (entryType == TarConstants.LF_GNUTYPE_SPARSE || entryType == TarConstants.LF_PAX_GLOBAL_EXTENDED_HEADER) {
          throw new ArchivePathLimitException("Archive uses unsupported extended metadata");
        }
      }
      return record;
    }

    private void chargeCurrentEntry()
        throws IOException {
      TarArchiveEntry entry = getCurrentEntry();
      if (entry != null && entry != _checkedEntry) {
        _budget.chargeExtendedHeader(entry);
        if (entry.isPaxHeader()) {
          validatePaxKeys(entry.getSize());
        }
        _checkedEntry = entry;
      }
    }

    private void validatePaxKeys(long size)
        throws IOException {
      if (size >= Integer.MAX_VALUE) {
        throw new ArchivePathLimitException("Archive extended header exceeds the path limit");
      }
      int length = (int) size;
      // Inspect the already budgeted body before Commons Compress handles sparse metadata. The buffer sits above
      // the expanded byte counter so replay does not charge the same bytes twice.
      _input.mark(length);
      byte[] bytes = _input.readNBytes(length);
      if (bytes.length != length) {
        throw new IOException("Truncated TAR PAX header");
      }
      _input.reset();
      // ISO-8859-1 preserves byte offsets, including for values written in UTF-8.
      String body = new String(bytes, StandardCharsets.ISO_8859_1);
      for (int start = 0; start < length; ) {
        if (body.charAt(start) == '\n') {
          // Commons Compress accepts blank lines between records.
          start++;
          continue;
        }
        int separator = body.indexOf(' ', start);
        int recordLength;
        try {
          recordLength = Integer.parseInt(body, start, separator, 10);
        } catch (IndexOutOfBoundsException | NumberFormatException e) {
          throw new IOException("Invalid TAR PAX record length");
        }
        if (recordLength > length - start || recordLength <= separator - start + 2) {
          throw new IOException("Invalid TAR PAX record length");
        }
        int end = start + recordLength;
        int equals = body.indexOf('=', separator + 1);
        if (equals < 0 || equals >= end - 1 || body.charAt(end - 1) != '\n') {
          throw new IOException("Invalid TAR PAX record");
        }
        String key = body.substring(separator + 1, equals);
        if (key.startsWith("GNU.sparse.")
            || ("SCHILY.filetype".equals(key) && "sparse".equals(body.substring(equals + 1, end - 1)))) {
          throw new ArchivePathLimitException("Archive uses unsupported sparse metadata");
        }
        start = end;
      }
    }
  }

  /// A request-scoped path budget shared by sequential archive extractions within that request.
  public static final class ArchivePathBudget {
    private static final int MAX_CONSECUTIVE_EXTENDED_HEADERS = 16;

    private final int _maxDepth;
    private final int _maxNameLength;
    private final int _maxConsecutiveExtendedHeaders;
    private long _remainingPathWork;

    public ArchivePathBudget(int maxDepth, int maxNameLength, long maxPathWork) {
      this(maxDepth, maxNameLength, maxPathWork, MAX_CONSECUTIVE_EXTENDED_HEADERS);
    }

    @VisibleForTesting
    ArchivePathBudget(int maxDepth, int maxNameLength, long maxPathWork, int maxConsecutiveExtendedHeaders) {
      Preconditions.checkArgument(
          maxDepth > 0 && maxNameLength > 0 && maxPathWork > 0 && maxConsecutiveExtendedHeaders > 0,
          "Archive path limits must be positive");
      _maxDepth = maxDepth;
      _maxNameLength = maxNameLength;
      _maxConsecutiveExtendedHeaders = maxConsecutiveExtendedHeaders;
      _remainingPathWork = maxPathWork;
    }

    @VisibleForTesting
    void checkExtendedHeaderDepth(int depth)
        throws ArchivePathLimitException {
      if (depth > _maxConsecutiveExtendedHeaders) {
        throw new ArchivePathLimitException("Archive has too many consecutive extended headers");
      }
    }

    private void chargeExtendedHeader(TarArchiveEntry entry)
        throws ArchivePathLimitException {
      // Allow a multibyte name plus its terminator, and one TAR record of framing for PAX metadata.
      long maxHeaderBytes = 4L * _maxNameLength + 1;
      if (entry.isPaxHeader()) {
        maxHeaderBytes += TarConstants.DEFAULT_RCDSIZE;
      } else if (!entry.isGNULongNameEntry() && !entry.isGNULongLinkEntry()) {
        return;
      }
      long size = entry.getSize();
      if (size < 0 || size > maxHeaderBytes || size > _remainingPathWork - TarConstants.DEFAULT_RCDSIZE) {
        throw new ArchivePathLimitException("Archive extended header exceeds the path limit");
      }
      _remainingPathWork -= size + TarConstants.DEFAULT_RCDSIZE;
    }

    private void charge(String entryName)
        throws ArchivePathLimitException {
      int nameLength = entryName.length();
      if (nameLength > _maxNameLength) {
        throw new ArchivePathLimitException("Archive entry name length exceeds the limit");
      }
      int depth = 0;
      boolean atComponentStart = true;
      for (int i = 0; i < nameLength; i++) {
        char character = entryName.charAt(i);
        if (character == ENTRY_NAME_SEPARATOR || character == File.separatorChar) {
          atComponentStart = true;
        } else if (atComponentStart) {
          if (++depth > _maxDepth) {
            throw new ArchivePathLimitException("Archive entry path depth exceeds the limit");
          }
          atComponentStart = false;
        }
      }
      // Each component can require processing a path prefix as long as the whole name.
      long pathWork = (long) Math.max(1, depth) * Math.max(1, nameLength);
      if (pathWork > _remainingPathWork) {
        throw new ArchivePathLimitException("Archive path processing exceeds the request limit");
      }
      _remainingPathWork -= pathWork;
    }
  }

  /// Signals that an archive entry exceeded a path limit.
  public static final class ArchivePathLimitException extends ArchiveExtractionLimitException {
    private static final long serialVersionUID = 1L;

    private ArchivePathLimitException(String message) {
      super(message);
    }
  }

  /// Un-tars one single file with the given file name from a compressed tar file.
  public static void untarOneFile(File inputFile, String fileName, File outputFile)
      throws IOException {
    try (InputStream fileIn = Files.newInputStream(inputFile.toPath());
        InputStream bufferedIn = new BufferedInputStream(fileIn);
        InputStream compressorIn = COMPRESSOR_STREAM_FACTORY.createCompressorInputStream(bufferedIn);
        ArchiveInputStream tarIn = new TarArchiveInputStream(compressorIn)) {
      ArchiveEntry entry;
      while ((entry = tarIn.getNextEntry()) != null) {
        if (!entry.isDirectory()) {
          String entryName = entry.getName();
          String[] parts = StringUtils.split(entryName, ENTRY_NAME_SEPARATOR);
          if (parts.length > 0 && parts[parts.length - 1].equals(fileName)) {
            try (OutputStream out = new BufferedOutputStream(Files.newOutputStream(outputFile.toPath()))) {
              IOUtils.copy(tarIn, out);
            }
            return;
          }
        }
      }
      throw new IOException(String.format("Failed to find file: %s in: %s", fileName, inputFile));
    } catch (CompressorException e) {
      throw new IOException(e);
    }
  }

  public static long copyWithRateLimiter(InputStream inputStream, FileOutputStream outputStream,
      long maxStreamRateInByte)
      throws IOException {
    Preconditions.checkState(inputStream != null, "inputStream is null");
    Preconditions.checkState(outputStream != null, "outputStream is null");
    FileDescriptor fd = outputStream.getFD();
    byte[] buffer = new byte[DEFAULT_BUFFER_SIZE];
    long count;
    int n;

    if (maxStreamRateInByte == SYNC_DISK_WRITE_WITH_UPSTREAM_RATE) {
      for (count = 0L; -1 != (n = inputStream.read(buffer)); count += (long) n) {
        outputStream.write(buffer, 0, n);
        fd.sync(); // flush the buffer timely to the disk so that the disk bandwidth wouldn't get saturated
      }
    } else {
      RateLimiter rateLimiter = RateLimiter.create(maxStreamRateInByte);
      for (count = 0L; -1 != (n = inputStream.read(buffer)); count += (long) n) {
        rateLimiter.acquire(n);
        outputStream.write(buffer, 0, n);
        fd.sync();
      }
    }
    return count;
  }
}
