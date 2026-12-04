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
package org.apache.pinot.perf;

import java.io.File;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.common.response.broker.BrokerResponseNative;
import org.apache.pinot.queries.BaseQueriesTest;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentLoader;
import org.apache.pinot.segment.local.segment.creator.impl.SegmentIndexCreationDriverImpl;
import org.apache.pinot.segment.local.segment.index.loader.IndexLoadingConfig;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.data.readers.RecordReader;
import org.apache.pinot.spi.utils.CommonConstants.Broker.Request.QueryOptionKey;
import org.apache.pinot.spi.utils.CommonConstants.Server;
import org.apache.pinot.spi.utils.ReadMode;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.options.ChainedOptionsBuilder;
import org.openjdk.jmh.runner.options.OptionsBuilder;


/// Compares the per-row evaluation of a filter expression on one dictionary-encoded column (`mode=off`) with the
/// evaluation over the dictionary (`auto`, `inverted`, `scan`, see the query option `expressionDictFilterMode`).
///
/// The main column, `FLAGS`, is a nullable LONG bit set with a dictionary and an inverted index. Its values
/// follow a Zipf-Mandelbrot distribution (weight `1 / (rank + 2)^1.4`), so a few values cover most rows. Bit 0 is
/// never set and bit 5 is set in a set of values that covers `failShare` of the rows, so the predicate
/// `BITAND(FLAGS, 33) = 0` is false for about `failShare` of the non-null rows. With `failShare = 0` the
/// predicate is true for every non-null row.
///
/// `CODE` is a uniform INT column with an inverted index. Each query starts with `CODE IN (...)`, with a list that
/// selects `selectivity` of the rows; with `selectivity = 1` the query has no `CODE` filter.
///
/// The setup runs the filter of each query in every mode and fails when a mode gives a different count than `off`. It
/// also checks that `auto` scans no entry in the filter when the bit-set predicate is true for every non-null row and
/// the dictionary of each segment is not above the default threshold. With `cardinality = 100000` the dictionaries
/// are above the threshold, so every mode uses the per-row path: these cases measure the cost of the check that falls
/// back.
///
/// Segments are kept in the temp directory between forks, one directory for each set of data parameters, because
/// building them takes much longer than one benchmark trial. Remove `DictionaryExpressionFilterBenchmark*` from the
/// temp directory after the run.
///
/// Run, after `./mvnw package -pl pinot-perf -am -DskipTests`:
/// ```
/// java -cp "pinot-perf/target/pinot-perf-pkg/lib/*" org.openjdk.jmh.Main BenchmarkDictionaryExpressionFilter \
///   -bm avgt -tu ms -wi 5 -i 5 -f 2 -prof gc -rf json -rff results.json
/// ```
///
/// `andRestrictionPushdown` sets the query option `andRestrictionPushdownMode`, to measure each mode with and without
/// the AND restriction push-down.
///
/// The default parameters give 1,920 combinations, which take about 13 hours on a 24-core machine. For a short run,
/// limit them, for example `-p _numRows=1000000 -p _cardinality=1200 -p _failShare=0.2` and
/// `-p _andRestrictionPushdown=NEVER`.
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Fork(value = 1, jvmArgsPrepend = {
    "--add-opens=java.base/java.nio=ALL-UNNAMED",
    "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
    "--add-opens=java.base/java.lang=ALL-UNNAMED",
    "--add-opens=java.base/java.util=ALL-UNNAMED",
    "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
    "--add-opens=java.base/jdk.internal.misc=ALL-UNNAMED"
})
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
@State(Scope.Benchmark)
public class BenchmarkDictionaryExpressionFilter extends BaseQueriesTest {

  public static void main(String[] args)
      throws Exception {
    ChainedOptionsBuilder opt =
        new OptionsBuilder().include(BenchmarkDictionaryExpressionFilter.class.getSimpleName());
    new Runner(opt.build()).run();
  }

  /// Change this when the data generator changes, so that old segments in the temp directory are not reused.
  private static final int DATA_VERSION = 3;
  private static final String TABLE_NAME = "T";
  private static final String FLAGS = "FLAGS";
  private static final String FLAGS_NO_INDEX = "FLAGS_NO_INDEX";
  private static final String CODE = "CODE";
  private static final String CATEGORY = "CATEGORY";
  private static final String STR_NUM = "STR_NUM";
  private static final String ENTITY_ID = "ENTITY_ID";
  private static final String MONTH = "MONTH";

  private static final int NUM_CODES = 8_000;
  private static final int NUM_STR_NUMS = 1_000;
  private static final int NUM_ENTITY_IDS = 15_000;
  private static final int NUM_MONTHS = 17;
  private static final double ZIPF_EXPONENT = 1.4;
  private static final int ZIPF_OFFSET = 2;
  private static final int FAIL_BIT = 5;
  private static final int NUM_BIT_POSITIONS = 37;

  private static final String BITSET_PREDICATE = "BITAND(FLAGS, 33) = 0";
  private static final String BITSET_NO_INDEX_PREDICATE = "BITAND(FLAGS_NO_INDEX, 33) = 0";
  private static final String CATEGORY_PREDICATE = "SUBSTR(CATEGORY, 0, 3) = 'K12'";
  private static final String STR_NUM_PREDICATE = "CAST(STR_NUM AS INT) BETWEEN 0 AND 15";

  private static final Schema SCHEMA = new Schema.SchemaBuilder()
      .setSchemaName(TABLE_NAME)
      .setEnableColumnBasedNullHandling(true)
      .addDimensionField(FLAGS, DataType.LONG, f -> f.setNullable(true))
      .addDimensionField(FLAGS_NO_INDEX, DataType.LONG, f -> f.setNullable(true))
      .addSingleValueDimension(CODE, DataType.INT)
      .addSingleValueDimension(CATEGORY, DataType.STRING)
      .addSingleValueDimension(STR_NUM, DataType.STRING)
      .addSingleValueDimension(ENTITY_ID, DataType.INT)
      .addSingleValueDimension(MONTH, DataType.INT)
      .build();

  private static final TableConfig TABLE_CONFIG = new TableConfigBuilder(TableType.OFFLINE)
      .setTableName(TABLE_NAME)
      .setInvertedIndexColumns(List.of(FLAGS, CODE, CATEGORY, STR_NUM))
      .build();

  /// The queries. Each one has a `%s` for the `CODE IN (...) AND ` prefix of the filter.
  public enum Query {
    /// Filter and count.
    COUNT("SELECT COUNT(*) FROM T WHERE %s" + BITSET_PREDICATE, true),
    /// A group by on two columns after the filter.
    GROUP_BY("SELECT ENTITY_ID, MONTH, COUNT(*) FROM T WHERE %s" + BITSET_PREDICATE
        + " GROUP BY ENTITY_ID, MONTH LIMIT 100000", true),
    /// Filter and count on a copy of the bit set without inverted index. Under null handling and without the AND
    /// restriction push-down, `auto` keeps the per-row path for it, because the scan of the dictionary ids would read
    /// the whole segment inside the AND.
    COUNT_NO_INDEX("SELECT COUNT(*) FROM T WHERE %s" + BITSET_NO_INDEX_PREDICATE, true),
    /// A string function on a STRING column with 8,000 values.
    SUBSTR("SELECT COUNT(*) FROM T WHERE %s" + CATEGORY_PREDICATE, false),
    /// A cast of a STRING column with 1,000 values.
    CAST("SELECT COUNT(*) FROM T WHERE %s" + STR_NUM_PREDICATE, false);

    private final String _template;
    private final boolean _onBitset;

    Query(String template, boolean onBitset) {
      _template = template;
      _onBitset = onBitset;
    }

    String sql(String codePrefix) {
      return String.format(_template, codePrefix);
    }

    /// The `SELECT COUNT(*)` query with the same filter, to compare the modes.
    String countSql(String codePrefix) {
      String sql = sql(codePrefix);
      int where = sql.indexOf(" WHERE ");
      String filter = sql.substring(where);
      int groupBy = filter.indexOf(" GROUP BY ");
      return "SELECT COUNT(*) FROM T" + (groupBy < 0 ? filter : filter.substring(0, groupBy));
    }
  }

  @Param({"1000000", "2500000"})
  private int _numRows;
  @Param("4")
  private int _numSegments;
  @Param({"1200", "3000", "100000"})
  private int _cardinality;
  @Param({"0", "0.2"})
  private double _failShare;
  @Param("300")
  private int _nullRows;
  @Param({"0.0001", "0.008", "0.08", "1.0"})
  private double _selectivity;
  @Param({"COUNT", "GROUP_BY", "COUNT_NO_INDEX", "SUBSTR", "CAST"})
  private Query _query;
  @Param({"off", "auto", "inverted", "scan"})
  private String _mode;
  /// The query option `andRestrictionPushdownMode`. `NEVER` is the server default. With `ALWAYS`, an AND hands the
  /// rows that its index children match to its scan-based composite children, such as the AND of a scan and the
  /// non-null rows that a column filter builds under null handling.
  @Param({"NEVER", "ALWAYS"})
  private String _andRestrictionPushdown;

  private List<IndexSegment> _indexSegments;
  private String _sql;
  private Map<String, String> _queryOptions;

  @Setup
  public void setUp()
      throws Exception {
    File dataDir = new File(FileUtils.getTempDirectory(),
        String.format("DictionaryExpressionFilterBenchmark_v%d_%d_%d_%d_%s_%d", DATA_VERSION, _numRows, _numSegments,
            _cardinality, _failShare, _nullRows));
    File doneMarker = new File(dataDir, "done");
    if (!doneMarker.exists()) {
      FileUtils.deleteQuietly(dataDir);
      long[] bitsetValues = generateBitsetValues(new Random(17), _cardinality, _failShare);
      for (int i = 0; i < _numSegments; i++) {
        buildSegment(dataDir, "segment" + i, bitsetValues, 1000L + i);
      }
      FileUtils.touch(doneMarker);
    }

    IndexLoadingConfig indexLoadingConfig = new IndexLoadingConfig(TABLE_CONFIG, SCHEMA);
    indexLoadingConfig.setReadMode(ReadMode.mmap);
    _indexSegments = new ArrayList<>();
    for (int i = 0; i < _numSegments; i++) {
      _indexSegments.add(ImmutableSegmentLoader.load(new File(dataDir, "segment" + i), indexLoadingConfig));
    }

    String codePrefix = codePrefix(_selectivity);
    _sql = _query.sql(codePrefix);
    _queryOptions = queryOptions(_mode, _andRestrictionPushdown);
    checkCorrectness(_query.countSql(codePrefix));
  }

  /// Shuts down the shared executor of [BaseQueriesTest]. This is safe because JMH forks a new JVM for each set of
  /// parameters.
  @TearDown
  public void tearDown() {
    for (IndexSegment indexSegment : _indexSegments) {
      indexSegment.destroy();
    }
    EXECUTOR_SERVICE.shutdownNow();
  }

  @Benchmark
  public BrokerResponseNative query() {
    return getBrokerResponse(_sql, _queryOptions);
  }

  private void checkCorrectness(String countSql) {
    BrokerResponseNative expected = getBrokerResponse(countSql, queryOptions("off", _andRestrictionPushdown));
    long expectedCount = getCount(expected, countSql, "off");
    for (String mode : List.of("auto", "inverted", "scan")) {
      BrokerResponseNative actual = getBrokerResponse(countSql, queryOptions(mode, _andRestrictionPushdown));
      long actualCount = getCount(actual, countSql, mode);
      if (actualCount != expectedCount) {
        throw new IllegalStateException(String.format("Mode %s gives %d rows, mode off gives %d, for: %s", mode,
            actualCount, expectedCount, countSql));
      }
      if (mode.equals("auto") && _query._onBitset && _failShare == 0
          && maxBitsetDictionaryLength() <= Server.DEFAULT_EXPRESSION_DICT_SIZE_THRESHOLD
          && actual.getNumEntriesScannedInFilter() != 0) {
        throw new IllegalStateException(String.format("Mode auto scans %d entries in the filter for: %s",
            actual.getNumEntriesScannedInFilter(), countSql));
      }
    }
  }

  private int maxBitsetDictionaryLength() {
    int max = 0;
    for (IndexSegment indexSegment : _indexSegments) {
      max = Math.max(max, indexSegment.getDataSource(FLAGS, SCHEMA).getDictionary().length());
    }
    return max;
  }

  private static long getCount(BrokerResponseNative response, String sql, String mode) {
    if (!response.getExceptions().isEmpty()) {
      throw new IllegalStateException("Mode " + mode + " fails for: " + sql + ": " + response.getExceptions());
    }
    return ((Number) response.getResultTable().getRows().get(0)[0]).longValue();
  }

  private static Map<String, String> queryOptions(String mode, String andRestrictionPushdown) {
    Map<String, String> options = new HashMap<>();
    options.put(QueryOptionKey.ENABLE_NULL_HANDLING, "true");
    options.put(QueryOptionKey.EXPRESSION_DICT_FILTER_MODE, mode);
    options.put(QueryOptionKey.AND_RESTRICTION_PUSHDOWN_MODE, andRestrictionPushdown);
    return options;
  }

  /// Returns `CODE IN (...) AND ` with codes that cover `selectivity` of the rows, or an empty string for 1.
  private static String codePrefix(double selectivity) {
    if (selectivity >= 1) {
      return "";
    }
    int numCodes = Math.max(1, (int) Math.round(selectivity * NUM_CODES));
    int[] codes = new Random(23).ints(0, NUM_CODES).distinct().limit(numCodes).sorted().toArray();
    return Arrays.stream(codes).mapToObj(Integer::toString).collect(Collectors.joining(",", "CODE IN (", ") AND "));
  }

  /// Returns `cardinality` distinct bit sets, ordered by rank (most frequent first). Each value has 1 to 5 bits
  /// (median 3) from 37 positions between 2 and 50. The fail bit is added to random values until they cover
  /// `failShare` of the rows.
  static long[] generateBitsetValues(Random random, int cardinality, double failShare) {
    List<Integer> positions = new ArrayList<>();
    for (int bit = 2; bit <= 50; bit++) {
      if (bit != FAIL_BIT) {
        positions.add(bit);
      }
    }
    Collections.shuffle(positions, random);
    positions = positions.subList(0, NUM_BIT_POSITIONS - 1);

    double[] weights = zipfWeights(cardinality);
    int[] order = random.ints(0, Integer.MAX_VALUE).limit(cardinality).toArray();
    Integer[] ranks = new Integer[cardinality];
    for (int i = 0; i < cardinality; i++) {
      ranks[i] = i;
    }
    Arrays.sort(ranks, (a, b) -> Integer.compare(order[a], order[b]));
    boolean[] fails = new boolean[cardinality];
    double failWeight = 0;
    for (int i = 0; i < cardinality && failWeight < failShare; i++) {
      fails[ranks[i]] = true;
      failWeight += weights[ranks[i]];
    }

    Set<Long> values = new LinkedHashSet<>();
    long[] result = new long[cardinality];
    for (int rank = 0; rank < cardinality; rank++) {
      long value;
      do {
        int numBits = 1;
        for (int i = 0; i < 4; i++) {
          numBits += random.nextBoolean() ? 1 : 0;
        }
        value = fails[rank] ? 1L << FAIL_BIT : 0;
        while (Long.bitCount(value) < numBits + (fails[rank] ? 1 : 0)) {
          value |= 1L << positions.get(random.nextInt(positions.size()));
        }
      } while (!values.add(value));
      result[rank] = value;
    }
    return result;
  }

  /// Returns the normalized weights `1 / (rank + 2)^1.4`, with rank starting at 1.
  private static double[] zipfWeights(int cardinality) {
    double[] weights = new double[cardinality];
    double sum = 0;
    for (int i = 0; i < cardinality; i++) {
      weights[i] = 1 / Math.pow(i + 1 + ZIPF_OFFSET, ZIPF_EXPONENT);
      sum += weights[i];
    }
    for (int i = 0; i < cardinality; i++) {
      weights[i] /= sum;
    }
    return weights;
  }

  private static double[] cumulative(double[] weights) {
    double[] cumulative = new double[weights.length];
    double sum = 0;
    for (int i = 0; i < weights.length; i++) {
      sum += weights[i];
      cumulative[i] = sum;
    }
    cumulative[weights.length - 1] = 1;
    return cumulative;
  }

  private static int sample(double[] cumulative, Random random) {
    int index = Arrays.binarySearch(cumulative, random.nextDouble());
    return Math.min(index < 0 ? -index - 1 : index, cumulative.length - 1);
  }

  private void buildSegment(File dataDir, String segmentName, long[] bitsetValues, long seed)
      throws Exception {
    double[] bitsetCumulative = cumulative(zipfWeights(bitsetValues.length));
    double[] entityIdCumulative = cumulative(zipfWeights(NUM_ENTITY_IDS));
    String[] categories = new String[NUM_CODES];
    for (int i = 0; i < NUM_CODES; i++) {
      categories[i] = String.format("%c%02d.%d", (char) ('A' + i % 26), (i / 26) % 100, i);
    }
    double nullProbability = (double) _nullRows / _numRows;
    int numRows = _numRows;

    LazyDataGenerator rows = new LazyDataGenerator() {
      private Random _random = new Random(seed);

      @Override
      public int size() {
        return numRows;
      }

      @Override
      public GenericRow next(GenericRow row, int index) {
        boolean isNull = _random.nextDouble() < nullProbability;
        Long bitset = isNull ? null : bitsetValues[sample(bitsetCumulative, _random)];
        row.putValue(FLAGS, bitset);
        row.putValue(FLAGS_NO_INDEX, bitset);
        int code = _random.nextInt(NUM_CODES);
        row.putValue(CODE, code);
        row.putValue(CATEGORY, categories[code]);
        row.putValue(STR_NUM, Integer.toString(_random.nextInt(NUM_STR_NUMS)));
        row.putValue(ENTITY_ID, sample(entityIdCumulative, _random));
        row.putValue(MONTH, _random.nextInt(NUM_MONTHS));
        return row;
      }

      @Override
      public void rewind() {
        _random = new Random(seed);
      }
    };

    SegmentGeneratorConfig config = new SegmentGeneratorConfig(TABLE_CONFIG, SCHEMA);
    config.setOutDir(dataDir.getPath());
    config.setTableName(TABLE_NAME);
    config.setSegmentName(segmentName);
    config.setDefaultNullHandlingEnabled(true);
    SegmentIndexCreationDriverImpl driver = new SegmentIndexCreationDriverImpl();
    try (RecordReader recordReader = new GeneratedDataRecordReader(rows)) {
      driver.init(config, recordReader);
      driver.build();
    }
  }

  @Override
  protected String getFilter() {
    return null;
  }

  @Override
  protected IndexSegment getIndexSegment() {
    return _indexSegments.get(0);
  }

  @Override
  protected List<IndexSegment> getIndexSegments() {
    return _indexSegments;
  }
}
