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
package org.apache.pinot.segment.spi.index;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.base.Preconditions;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.pinot.segment.spi.codec.CodecSpecParser;
import org.apache.pinot.segment.spi.compression.ChunkCompressionType;
import org.apache.pinot.segment.spi.compression.DictIdCompressionType;
import org.apache.pinot.spi.config.table.FieldConfig;
import org.apache.pinot.spi.config.table.FieldConfig.CompressionCodec;
import org.apache.pinot.spi.config.table.FieldConfig.EncodingType;
import org.apache.pinot.spi.config.table.IndexConfig;
import org.apache.pinot.spi.utils.DataSizeUtils;


public class ForwardIndexConfig extends IndexConfig {
  public static final String MAX_NUM_MULTI_VALUES = "maxNumMultiValues";

  /// Default maximum number of values in a single multi-value entry of the mutable forward index.
  public static final int DEFAULT_MAX_NUM_MULTI_VALUES = 1000;

  // Bound one fixed-width raw entry to about 1 MiB even with 16-byte values.
  private static final int MAX_SUPPORTED_NUM_MULTI_VALUES = 65_536;

  // The defaults are volatile for the same reason as the compression type below. A call that starts after a setter
  // returns sees the new value, which getDefault() relies on to stop returning a config built under the old one.
  private static volatile int _defaultRawIndexWriterVersion = 4;
  private static volatile ChunkSizeDefault _defaultTargetMaxChunkSize = new ChunkSizeDefault("1MB", 1024 * 1024);
  private static volatile int _defaultTargetDocsPerChunk = 1000;
  private static volatile ChunkCompressionType _defaultCompressionType = ChunkCompressionType.LZ4;

  /// The default target max chunk size and its parsed byte count, published as one object so that they always match:
  /// a config whose size equals the default takes the default's byte count instead of parsing it.
  private static final class ChunkSizeDefault {
    final String _size;
    final int _bytes;

    ChunkSizeDefault(String size, int bytes) {
      _size = size;
      _bytes = bytes;
    }
  }

  public static int getDefaultRawWriterVersion() {
    return _defaultRawIndexWriterVersion;
  }

  public static void setDefaultRawIndexWriterVersion(int defaultRawIndexWriterVersion) {
    _defaultRawIndexWriterVersion = defaultRawIndexWriterVersion;
  }

  public static String getDefaultTargetMaxChunkSize() {
    return _defaultTargetMaxChunkSize._size;
  }

  public static int getDefaultTargetMaxChunkSizeBytes() {
    return _defaultTargetMaxChunkSize._bytes;
  }

  /// Parses before publishing, so an invalid size throws and leaves the current default unchanged.
  public static void setDefaultTargetMaxChunkSize(String defaultTargetMaxChunkSize) {
    _defaultTargetMaxChunkSize =
        new ChunkSizeDefault(defaultTargetMaxChunkSize, (int) DataSizeUtils.toBytes(defaultTargetMaxChunkSize));
  }

  public static int getDefaultTargetDocsPerChunk() {
    return _defaultTargetDocsPerChunk;
  }

  public static void setDefaultTargetDocsPerChunk(int defaultTargetDocsPerChunk) {
    _defaultTargetDocsPerChunk = defaultTargetDocsPerChunk;
  }

  /// The chunk compression type for a raw column whose table config does not name one. Defaults to LZ4.
  ///
  /// This is the raw value: the exemption that keeps metrics uncompressed is applied by the caller, in
  /// `ForwardIndexType` (pinot-segment-local), so a caller resolving a default for a specific column must
  /// go through that rather than reading this directly.
  ///
  /// `volatile` because it is written by a starter thread and read by segment-build threads, and the
  /// thread-start happens-before does not cover every launch path: `startBootstrapServicesInParallel`
  /// initialises roles on sibling threads, and the PinotServiceManager REST endpoint adds a role to a JVM
  /// that is already serving. A stale read here silently changes what gets written to disk.
  public static ChunkCompressionType getDefaultCompressionType() {
    return _defaultCompressionType;
  }

  /// Sets the default compression type from the codec vocabulary a table config uses.
  ///
  /// The codec must be applicable to a raw forward index, because this default is applied in
  /// `ForwardIndexCreatorFactory` after table config validation has run: a codec the table config path
  /// would have rejected has nothing left to catch it, and `DELTA` / `DELTADELTA` in particular throw on
  /// any chunk whose size is not a multiple of 4 bytes.
  ///
  /// `GZIP` is rejected as well, despite being applicable to a raw index. Its decompressor keeps a single
  /// mutable `Inflater`, and a chunk reader shares one decompressor across all of a column's reader
  /// contexts, so concurrent queries on a GZIP column already race. Naming it per column is an existing,
  /// opt-in exposure; making it the default would put every raw non-metric column on that path.
  public static void setDefaultCompressionCodec(CompressionCodec codec) {
    Preconditions.checkArgument(codec != null, "Compression codec must not be null");
    Preconditions.checkArgument(codec.isApplicableToRawIndex(),
        "Compression codec: %s is not applicable to raw forward indexes", codec);
    Preconditions.checkArgument(codec != CompressionCodec.GZIP,
        "Compression codec: GZIP cannot be a default because its decompressor is not thread-safe; it can "
            + "still be set on an individual column");
    ChunkCompressionType compressionType = toChunkCompressionType(codec);
    // Unreachable today -- the only codec mapping to null is MV_ENTRY_DICT, which the applicability check
    // above already rejects -- but kept so a future raw-applicable codec without a chunk type cannot leave
    // the default null and NPE in ChunkCompressorFactory instead.
    Preconditions.checkArgument(compressionType != null, "Compression codec: %s has no chunk compression type", codec);
    _defaultCompressionType = compressionType;
  }

  /// The codecs [#setDefaultCompressionCodec] accepts. Exposed so callers can name them when reporting a
  /// rejection, instead of restating the rule and letting the two drift.
  public static List<CompressionCodec> getAcceptableDefaultCompressionCodecs() {
    return Arrays.stream(CompressionCodec.values())
        .filter(c -> c.isApplicableToRawIndex() && c != CompressionCodec.GZIP).collect(Collectors.toList());
  }

  /// The chunk compression type a [CompressionCodec] maps to, or `null` when the codec names a
  /// dictionary-id format rather than a chunk codec. This is the one authoritative mapping; note it is
  /// deliberately not name-based, since the CLP family maps onto `PASS_THROUGH`.
  ///
  /// Private on purpose: it maps codecs that [#setDefaultCompressionCodec] exists to reject, so exposing it
  /// would offer a way around those guards.
  @Nullable
  private static ChunkCompressionType toChunkCompressionType(CompressionCodec codec) {
    switch (codec) {
      case PASS_THROUGH:
      case CLP:
      case CLPV2:
      case CLPV2_ZSTD:
      case CLPV2_LZ4:
        return ChunkCompressionType.PASS_THROUGH;
      case SNAPPY:
        return ChunkCompressionType.SNAPPY;
      case ZSTANDARD:
        return ChunkCompressionType.ZSTANDARD;
      case LZ4:
        return ChunkCompressionType.LZ4;
      case GZIP:
        return ChunkCompressionType.GZIP;
      case DELTA:
        return ChunkCompressionType.DELTA;
      case DELTADELTA:
        return ChunkCompressionType.DELTADELTA;
      case MV_ENTRY_DICT:
        return null;
      default:
        throw new IllegalStateException("Unsupported compression codec: " + codec);
    }
  }

  /// Default config per encoding type, indexed by ordinal. Rebuilt by [#getDefault] when a static default it captured
  /// has changed since. Racy publication is safe because the config is immutable and its fields are final.
  private static final ForwardIndexConfig[] DEFAULTS = new ForwardIndexConfig[EncodingType.values().length];

  /// Returns the config used for a column that has no forward index config. The instance is shared, because this is
  /// called for every column whenever index configs are resolved, such as on every reload check. Sharing is safe
  /// because the config is immutable, including its [#getConfigs()] map.
  ///
  /// Reuse is best effort: concurrent callers can get different instances for the same defaults, so a different
  /// instance does not mean a default changed. The reverse holds: a call that starts after a static default the
  /// builder captures has changed never returns an instance built before the change. So a cache keyed on the returned
  /// instance never keeps a config from before a change, though it may rebuild when nothing changed.
  public static ForwardIndexConfig getDefault(EncodingType encodingType) {
    int ordinal = encodingType.ordinal();
    ForwardIndexConfig config = DEFAULTS[ordinal];
    if (config == null || !config.hasCurrentStaticDefaults()) {
      config = new Builder(encodingType).build();
      DEFAULTS[ordinal] = config;
    }
    return config;
  }

  /// Every static default the [Builder] captures must be checked here, or [#getDefault] keeps returning a stale config
  /// after it changes. The compression type default is not captured: it is applied when an index is created.
  private boolean hasCurrentStaticDefaults() {
    ChunkSizeDefault chunkSizeDefault = _defaultTargetMaxChunkSize;
    return _rawIndexWriterVersion == _defaultRawIndexWriterVersion
        && _targetMaxChunkSize.equals(chunkSizeDefault._size)
        && _targetMaxChunkSizeBytes == chunkSizeDefault._bytes
        && _targetDocsPerChunk == _defaultTargetDocsPerChunk;
  }

  public static ForwardIndexConfig getDisabled() {
    return new Builder(EncodingType.DICTIONARY).withDisabled(true).build();
  }

  private final EncodingType _encodingType;
  @Nullable
  private final CompressionCodec _compressionCodec;
  @Nullable
  private final String _codecSpec;
  private final boolean _deriveNumDocsPerChunk;
  private final int _rawIndexWriterVersion;
  private final String _targetMaxChunkSize;
  private final int _targetMaxChunkSizeBytes;
  private final int _targetDocsPerChunk;
  @Nullable
  private final Integer _maxNumMultiValues;

  @Nullable
  private final ChunkCompressionType _chunkCompressionType;
  @Nullable
  private final DictIdCompressionType _dictIdCompressionType;
  @Nullable
  private final Map<String, Object> _configs;

  @JsonCreator
  private ForwardIndexConfig(@JsonProperty("disabled") @Nullable Boolean disabled,
      @JsonProperty("encodingType") @Nullable EncodingType encodingType,
      @JsonProperty("compressionCodec") @Nullable CompressionCodec compressionCodec,
      @Deprecated @JsonProperty("chunkCompressionType") @Nullable ChunkCompressionType chunkCompressionType,
      @Deprecated @JsonProperty("dictIdCompressionType") @Nullable DictIdCompressionType dictIdCompressionType,
      @JsonProperty("codecSpec") @Nullable String codecSpec,
      @JsonProperty("deriveNumDocsPerChunk") @Nullable Boolean deriveNumDocsPerChunk,
      @JsonProperty("rawIndexWriterVersion") @Nullable Integer rawIndexWriterVersion,
      @JsonProperty("targetMaxChunkSize") @Nullable String targetMaxChunkSize,
      @JsonProperty("targetDocsPerChunk") @Nullable Integer targetDocsPerChunk,
      @JsonProperty(MAX_NUM_MULTI_VALUES) @Nullable Integer maxNumMultiValues,
      @JsonProperty("configs") @Nullable Map<String, Object> configs) {
    super(disabled);
    // Backward-compat for legacy JSON that lacks `encodingType`: default to DICTIONARY (matches the historical
    // implicit behavior where ForwardIndexConfig had no encoding distinction). Programmatic callers must use
    // Builder(EncodingType) and pass an explicit value, typically from FieldConfig.getEncodingType().
    _encodingType = encodingType == null ? EncodingType.DICTIONARY : encodingType;
    _compressionCodec = getActualCompressionCodec(compressionCodec, chunkCompressionType, dictIdCompressionType);
    if (_compressionCodec != null && codecSpec != null) {
      throw new IllegalArgumentException("compressionCodec and codecSpec are mutually exclusive");
    }
    if (codecSpec != null && _encodingType != EncodingType.RAW) {
      throw new IllegalArgumentException("codecSpec requires RAW forward-index encoding");
    }
    _codecSpec = codecSpec == null ? null : CodecSpecParser.parse(codecSpec).toDslString();
    _deriveNumDocsPerChunk = Boolean.TRUE.equals(deriveNumDocsPerChunk);
    _rawIndexWriterVersion = rawIndexWriterVersion == null ? _defaultRawIndexWriterVersion : rawIndexWriterVersion;
    // Read the size and its byte count from one snapshot, so a concurrent setter cannot pair one default's size with
    // another's byte count
    ChunkSizeDefault chunkSizeDefault = _defaultTargetMaxChunkSize;
    _targetMaxChunkSize = targetMaxChunkSize == null ? chunkSizeDefault._size : targetMaxChunkSize;
    // Skip parsing the default size (the builder always passes one): the regex parse dominates construction cost
    _targetMaxChunkSizeBytes = _targetMaxChunkSize.equals(chunkSizeDefault._size)
        ? chunkSizeDefault._bytes
        : (int) DataSizeUtils.toBytes(_targetMaxChunkSize);
    _targetDocsPerChunk = targetDocsPerChunk == null ? _defaultTargetDocsPerChunk : targetDocsPerChunk;
    Preconditions.checkArgument(
        maxNumMultiValues == null || (maxNumMultiValues > 0 && maxNumMultiValues <= MAX_SUPPORTED_NUM_MULTI_VALUES),
        "%s must be between 1 and %s, found: %s", MAX_NUM_MULTI_VALUES, MAX_SUPPORTED_NUM_MULTI_VALUES,
        maxNumMultiValues);
    _maxNumMultiValues = maxNumMultiValues;
    // Read-only: the default config is shared JVM-wide by getDefault(), and Builder(other) passes this map on as is.
    // A null value is allowed in JSON, so the copy is wrapped rather than built with Map.copyOf().
    _configs = configs == null || configs.isEmpty() ? Map.of() : Collections.unmodifiableMap(new HashMap<>(configs));
    if (_compressionCodec != null) {
      _chunkCompressionType = toChunkCompressionType(_compressionCodec);
      _dictIdCompressionType =
          _compressionCodec == CompressionCodec.MV_ENTRY_DICT ? DictIdCompressionType.MV_ENTRY_DICT : null;
    } else {
      _dictIdCompressionType = null;
      _chunkCompressionType = null;
    }
  }

  @Nullable
  public static CompressionCodec getActualCompressionCodec(@Nullable CompressionCodec compressionCodec,
      @Nullable ChunkCompressionType chunkCompressionType, @Nullable DictIdCompressionType dictIdCompressionType) {
    if (compressionCodec != null) {
      return compressionCodec;
    }
    if (chunkCompressionType != null && dictIdCompressionType != null) {
      throw new IllegalArgumentException("chunkCompressionType and dictIdCompressionType should not be used together");
    }
    if (chunkCompressionType != null) {
      switch (chunkCompressionType) {
        case PASS_THROUGH:
          return CompressionCodec.PASS_THROUGH;
        case SNAPPY:
          return CompressionCodec.SNAPPY;
        case ZSTANDARD:
          return CompressionCodec.ZSTANDARD;
        case LZ4:
          return CompressionCodec.LZ4;
        case DELTA:
          return CompressionCodec.DELTA;
        case DELTADELTA:
          return CompressionCodec.DELTADELTA;
        default:
          throw new IllegalStateException("Unsupported chunk compression type: " + chunkCompressionType);
      }
    } else if (dictIdCompressionType != null) {
      switch (dictIdCompressionType) {
        case MV_ENTRY_DICT:
          return CompressionCodec.MV_ENTRY_DICT;
        default:
          throw new IllegalStateException("Unsupported dictionary compression type: " + dictIdCompressionType);
      }
    } else {
      return null;
    }
  }

  @Nullable
  public CompressionCodec getCompressionCodec() {
    return _compressionCodec;
  }

  /// Returns the structurally normalized codec specification, or `null` for the legacy compression path.
  ///
  /// Any non-null specification selects the V7 on-disk format, which honors `targetDocsPerChunk` but not
  /// `rawIndexWriterVersion`, `deriveNumDocsPerChunk` or `targetMaxChunkSize`. Before enabling it, upgrade every
  /// component that may build or read segments. Before rolling those components back, remove the specification and
  /// regenerate or re-push affected segments so the deep-store copy is in a legacy format; a reload alone only
  /// rewrites the server-local copy and a later re-download would bring back an unreadable V7 index.
  @Nullable
  public String getCodecSpec() {
    return _codecSpec;
  }

  public boolean isDeriveNumDocsPerChunk() {
    return _deriveNumDocsPerChunk;
  }

  public int getRawIndexWriterVersion() {
    return _rawIndexWriterVersion;
  }

  public String getTargetMaxChunkSize() {
    return _targetMaxChunkSize;
  }

  public int getTargetDocsPerChunk() {
    return _targetDocsPerChunk;
  }

  /// Optional per-row limit (1–65,536) for a multi-value column. Vector indexes use their configured dimension.
  /// If omitted, realtime ingestion uses [#DEFAULT_MAX_NUM_MULTI_VALUES] and batch builds have no limit from
  /// this setting.
  /// Set a string in `fieldConfigList[].properties.maxNumMultiValues` or an integer in
  /// `fieldConfigList[].indexes.forward.maxNumMultiValues`. Pinot reads the limit when creating a consuming segment.
  /// Upgrade consuming replicas and batch builders to a build that supports this setting before enabling it.
  @JsonInclude(JsonInclude.Include.NON_NULL)
  @Nullable
  public Integer getMaxNumMultiValues() {
    return _maxNumMultiValues;
  }

  @JsonIgnore
  public int getTargetMaxChunkSizeBytes() {
    return _targetMaxChunkSizeBytes;
  }

  @JsonIgnore
  @Nullable
  public ChunkCompressionType getChunkCompressionType() {
    return _chunkCompressionType;
  }

  @JsonIgnore
  @Nullable
  public DictIdCompressionType getDictIdCompressionType() {
    return _dictIdCompressionType;
  }

  @JsonIgnore
  @Nullable
  public Map<String, Object> getConfigs() {
    return _configs;
  }

  public EncodingType getEncodingType() {
    return _encodingType;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof ForwardIndexConfig)) {
      return false;
    }
    if (!super.equals(o)) {
      return false;
    }
    ForwardIndexConfig that = (ForwardIndexConfig) o;
    return _compressionCodec == that._compressionCodec
        && Objects.equals(_codecSpec, that._codecSpec)
        && _deriveNumDocsPerChunk == that._deriveNumDocsPerChunk
        && _rawIndexWriterVersion == that._rawIndexWriterVersion
        && Objects.equals(_targetMaxChunkSize, that._targetMaxChunkSize)
        && _targetDocsPerChunk == that._targetDocsPerChunk
        && Objects.equals(_maxNumMultiValues, that._maxNumMultiValues)
        && _encodingType == that._encodingType;
  }

  @Override
  public int hashCode() {
    return Objects.hash(super.hashCode(), _compressionCodec, _codecSpec, _deriveNumDocsPerChunk, _rawIndexWriterVersion,
        _targetMaxChunkSize, _targetDocsPerChunk, _maxNumMultiValues, _encodingType);
  }

  public static class Builder {
    private boolean _disabled = false;
    private final EncodingType _encodingType;
    @Nullable
    private CompressionCodec _compressionCodec;
    @Nullable
    private String _codecSpec;
    private boolean _deriveNumDocsPerChunk = false;
    private int _rawIndexWriterVersion = _defaultRawIndexWriterVersion;
    private String _targetMaxChunkSize = _defaultTargetMaxChunkSize._size;
    private int _targetDocsPerChunk = _defaultTargetDocsPerChunk;
    @Nullable
    private Integer _maxNumMultiValues;
    private Map<String, Object> _configs = new HashMap<>();

    /// Constructs a builder with the given forward-index encoding. Callers should pass `FieldConfig.getEncodingType()`
    /// so the forward-index encoding stays consistent with the column-level encoding.
    public Builder(EncodingType encodingType) {
      _encodingType = Preconditions.checkNotNull(encodingType, "encodingType must not be null");
    }

    public Builder(ForwardIndexConfig other) {
      this(other, other._encodingType);
    }

    /// Copies all fields from `other` but overrides the forward-index encoding to `encodingType`.
    /// Used at segment creation when an optimizer flips the column to RAW after the configured encoding was
    /// `DICTIONARY`.
    public Builder(ForwardIndexConfig other, EncodingType encodingType) {
      _disabled = other.isDisabled();
      _encodingType = Preconditions.checkNotNull(encodingType, "encodingType must not be null");
      _compressionCodec = other._compressionCodec;
      _codecSpec = other._codecSpec;
      _deriveNumDocsPerChunk = other._deriveNumDocsPerChunk;
      _rawIndexWriterVersion = other._rawIndexWriterVersion;
      _targetMaxChunkSize = other._targetMaxChunkSize;
      _targetDocsPerChunk = other._targetDocsPerChunk;
      _maxNumMultiValues = other._maxNumMultiValues;
      _configs = other._configs;
    }

    public Builder withDisabled(boolean disabled) {
      _disabled = disabled;
      return this;
    }

    /// Selects the legacy compression path. A non-null value clears the codec-spec setting; `null` clears only the
    /// legacy codec and leaves any codec specification unchanged.
    public Builder withCompressionCodec(@Nullable CompressionCodec compressionCodec) {
      _compressionCodec = compressionCodec;
      if (compressionCodec != null) {
        _codecSpec = null;
      }
      return this;
    }

    /// Selects the codec-spec path. A non-null value clears the legacy compression codec; `null` clears only the codec
    /// specification and leaves any legacy compression codec unchanged. Thus the last non-null compression setting
    /// selects the active path.
    public Builder withCodecSpec(@Nullable String codecSpec) {
      _codecSpec = codecSpec;
      if (codecSpec != null) {
        _compressionCodec = null;
      }
      return this;
    }

    public Builder withDeriveNumDocsPerChunk(boolean deriveNumDocsPerChunk) {
      _deriveNumDocsPerChunk = deriveNumDocsPerChunk;
      return this;
    }

    public Builder withRawIndexWriterVersion(int rawIndexWriterVersion) {
      _rawIndexWriterVersion = rawIndexWriterVersion;
      return this;
    }

    public Builder withTargetMaxChunkSize(int targetMaxChunkSize) {
      _targetMaxChunkSize = DataSizeUtils.fromBytes(targetMaxChunkSize);
      return this;
    }

    public Builder withTargetDocsPerChunk(int targetDocsPerChunk) {
      _targetDocsPerChunk = targetDocsPerChunk;
      return this;
    }

    public Builder withMaxNumMultiValues(@Nullable Integer maxNumMultiValues) {
      _maxNumMultiValues = maxNumMultiValues;
      return this;
    }

    @Deprecated
    public Builder withCompressionType(ChunkCompressionType chunkCompressionType) {
      if (chunkCompressionType == null) {
        return this;
      }
      _codecSpec = null;
      switch (chunkCompressionType) {
        case LZ4:
        case LZ4_LENGTH_PREFIXED:
          _compressionCodec = CompressionCodec.LZ4;
          break;
        case PASS_THROUGH:
          _compressionCodec = CompressionCodec.PASS_THROUGH;
          break;
        case SNAPPY:
          _compressionCodec = CompressionCodec.SNAPPY;
          break;
        case ZSTANDARD:
          _compressionCodec = CompressionCodec.ZSTANDARD;
          break;
        default:
          throw new IllegalArgumentException("Unsupported chunk compression type: " + chunkCompressionType);
      }
      return this;
    }

    @Deprecated
    public Builder withDictIdCompressionType(DictIdCompressionType dictIdCompressionType) {
      if (dictIdCompressionType == null) {
        return this;
      }
      Preconditions.checkArgument(dictIdCompressionType == DictIdCompressionType.MV_ENTRY_DICT,
          "Unsupported dictionary compression type: " + dictIdCompressionType);
      _compressionCodec = CompressionCodec.MV_ENTRY_DICT;
      _codecSpec = null;
      return this;
    }

    public Builder withLegacyProperties(Map<String, Map<String, String>> propertiesByCol, String colName) {
      if (propertiesByCol != null) {
        Map<String, String> colProps = propertiesByCol.get(colName);
        if (colProps != null) {
          withLegacyProperties(colProps);
        }
      }
      return this;
    }

    public Builder withLegacyProperties(Map<String, String> properties) {
      String newDerive = properties.get(FieldConfig.DERIVE_NUM_DOCS_PER_CHUNK_RAW_INDEX_KEY);
      if (newDerive != null) {
        withDeriveNumDocsPerChunk(Boolean.parseBoolean(newDerive));
      }
      String newRawIndexVersion = properties.get(FieldConfig.RAW_INDEX_WRITER_VERSION);
      if (newRawIndexVersion != null) {
        withRawIndexWriterVersion(Integer.parseInt(newRawIndexVersion));
      }
      return this;
    }

    public ForwardIndexConfig build() {
      return new ForwardIndexConfig(_disabled, _encodingType, _compressionCodec, null, null, _codecSpec,
          _deriveNumDocsPerChunk, _rawIndexWriterVersion, _targetMaxChunkSize, _targetDocsPerChunk,
          _maxNumMultiValues, _configs);
    }
  }
}
