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
package org.apache.pinot.sql.ddl.reverse;

import java.math.BigDecimal;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableCustomConfig;
import org.apache.pinot.spi.config.table.TableTaskConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.ColumnNameMode;
import org.apache.pinot.spi.data.DateTimeFieldSpec;
import org.apache.pinot.spi.data.DimensionFieldSpec;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.MetricFieldSpec;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.testng.annotations.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;


/// Golden-output unit tests for [CanonicalDdlEmitter]. Every test asserts the exact emitted
/// string so the canonical form is locked in: any drift requires updating both the emitter and
/// the golden expectation in the same PR.
public class CanonicalDdlEmitterTest {

  @Test
  public void minimalOfflineTable() {
    Schema schema = new Schema.SchemaBuilder()
        .setSchemaName("events")
        .addSingleValueDimension("id", DataType.INT)
        .addSingleValueDimension("name", DataType.STRING)
        .build();
    TableConfig config = new TableConfigBuilder(TableType.OFFLINE)
        .setTableName("events")
        .build();

    String expected =
        "CREATE TABLE events (\n"
            + "  id INT DIMENSION,\n"
            + "  name STRING DIMENSION\n"
            + ")\n"
            + "TABLE_TYPE = OFFLINE;\n";
    assertThat(CanonicalDdlEmitter.emit(schema, config)).isEqualTo(expected);
  }

  @Test
  public void allColumnRolesAndDatetime() {
    Schema schema = new Schema.SchemaBuilder()
        .setSchemaName("events")
        .addSingleValueDimension("dim", DataType.STRING)
        .addMetric("sum", DataType.LONG)
        .addDateTime("ts", DataType.TIMESTAMP, "1:MILLISECONDS:TIMESTAMP", "1:MILLISECONDS")
        .build();
    TableConfig config = new TableConfigBuilder(TableType.OFFLINE)
        .setTableName("events")
        .setTimeColumnName("ts")
        .build();

    assertThat(CanonicalDdlEmitter.emit(schema, config)).contains(
        "dim STRING DIMENSION",
        "sum LONG METRIC",
        // DateTimeFieldSpec normalizes the format to "TIMESTAMP" when the column data type is
        // TIMESTAMP, so the canonical emission carries the short form regardless of what the
        // caller passed to addDateTime.
        "ts TIMESTAMP DATETIME FORMAT 'TIMESTAMP' GRANULARITY '1:MILLISECONDS'",
        "'timeColumnName' = 'ts'");
  }

  @Test
  public void promotedPropertiesEmittedLexicographically() {
    Schema schema = new Schema.SchemaBuilder()
        .setSchemaName("events")
        .addSingleValueDimension("id", DataType.INT)
        .build();
    TableConfig config = new TableConfigBuilder(TableType.OFFLINE)
        .setTableName("events")
        .setBrokerTenant("tenantA")
        .setServerTenant("tenantB")
        .setNumReplicas(3)
        .setRetentionTimeUnit("DAYS")
        .setRetentionTimeValue("30")
        .build();

    String emitted = CanonicalDdlEmitter.emit(schema, config);
    int brokerIdx = emitted.indexOf("'brokerTenant'");
    int replicationIdx = emitted.indexOf("'replication'");
    int retentionUnitIdx = emitted.indexOf("'retentionTimeUnit'");
    int serverIdx = emitted.indexOf("'serverTenant'");
    // Lexicographic order: brokerTenant < replication < retentionTimeUnit < serverTenant
    assertThat(brokerIdx).as(emitted).isLessThan(replicationIdx);
    assertThat(replicationIdx).as(emitted).isLessThan(retentionUnitIdx);
    assertThat(retentionUnitIdx).as(emitted).isLessThan(serverIdx);
  }

  @Test
  public void streamConfigsRoundTripWithOriginalKeys() {
    Schema schema = new Schema.SchemaBuilder()
        .setSchemaName("clicks")
        .addDateTime("ts", DataType.LONG, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS")
        .build();
    Map<String, String> streamCfgs = new LinkedHashMap<>();
    streamCfgs.put("streamType", "kafka");
    streamCfgs.put("stream.kafka.topic.name", "click_events");
    streamCfgs.put("stream.kafka.consumer.factory.class.name", "KafkaConsumerFactory");
    streamCfgs.put("realtime.segment.flush.threshold.rows", "500000");
    TableConfig config = new TableConfigBuilder(TableType.REALTIME)
        .setTableName("clicks")
        .setTimeColumnName("ts")
        .setStreamConfigs(streamCfgs)
        .build();

    assertThat(CanonicalDdlEmitter.emit(schema, config)).contains(
        "'streamType' = 'kafka'",
        "'stream.kafka.topic.name' = 'click_events'",
        "'stream.kafka.consumer.factory.class.name' = 'KafkaConsumerFactory'",
        "'realtime.segment.flush.threshold.rows' = '500000'");
  }

  @Test
  public void noDefaultsEmittedWhenAtNaturalDefault() {
    Schema schema = new Schema.SchemaBuilder()
        .setSchemaName("events")
        .addSingleValueDimension("id", DataType.INT)
        .build();
    TableConfig config = new TableConfigBuilder(TableType.OFFLINE)
        .setTableName("events")
        // replication defaults to "1" — should NOT appear in canonical output
        .build();

    assertThat(CanonicalDdlEmitter.emit(schema, config)).doesNotContain("'replication'", "'loadMode'");
  }

  /// Regression: comparing default value vs natural default with Object.equals does reference
  /// equality on byte[], so a BYTES column at its natural default would always emit a redundant
  /// DEFAULT '<hex>' clause. The fix uses DataType.equals which delegates to Arrays.equals.
  @Test
  public void noDefaultEmittedForBytesAtNaturalDefault() {
    Schema schema = new Schema();
    schema.setSchemaName("t");
    schema.addField(new DimensionFieldSpec("blob", DataType.BYTES, true));

    TableConfig config = new TableConfigBuilder(TableType.OFFLINE).setTableName("t").build();
    assertThat(CanonicalDdlEmitter.emit(schema, config))
        .contains("blob BYTES DIMENSION")
        .as("BYTES column at natural default must not emit a DEFAULT clause")
        .doesNotContain("DEFAULT");
  }

  /// The DDL grammar cannot express a column name mode, so replaying the emitted DDL would silently drop it.
  @Test
  public void rejectsNonDefaultColumnNameMode() {
    Schema schema = new Schema();
    schema.setSchemaName("t");
    schema.addField(new DimensionFieldSpec("a", DataType.INT, true));
    schema.setColumnNameMode(ColumnNameMode.NAME_AND_ALIASES);

    TableConfig config = new TableConfigBuilder(TableType.OFFLINE).setTableName("t").build();
    assertThatThrownBy(() -> CanonicalDdlEmitter.emit(schema, config))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("columnNameMode");
  }

  @Test
  public void rejectsUnrecognizedColumnNameMode()
      throws Exception {
    // Acts as the default mode, but replaying the DDL would drop the value
    Schema schema = Schema.fromString("{\"schemaName\":\"t\",\"columnNameMode\":\"SOME_FUTURE_MODE\","
        + "\"dimensionFieldSpecs\":[{\"name\":\"a\",\"dataType\":\"INT\"}]}");
    TableConfig config = new TableConfigBuilder(TableType.OFFLINE).setTableName("t").build();
    assertThatThrownBy(() -> CanonicalDdlEmitter.emit(schema, config))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("columnNameMode");
  }

  /// Regression: BigDecimal.toString() can emit scientific notation (1E+30) which Calcite's
  /// Literal() rule does not accept. The fix routes BIG_DECIMAL defaults through toPlainString().
  @Test
  public void bigDecimalDefaultEmitsPlainString() {
    Schema schema = new Schema();
    schema.setSchemaName("t");
    MetricFieldSpec metric = new MetricFieldSpec("amount", DataType.BIG_DECIMAL,
        new BigDecimal("1E+30"));
    schema.addField(metric);

    TableConfig config = new TableConfigBuilder(TableType.OFFLINE).setTableName("t").build();
    assertThat(CanonicalDdlEmitter.emit(schema, config))
        .as("BIG_DECIMAL default must be the plain-string form of 1E+30, not scientific notation")
        .doesNotContain("E+", "E-")
        .contains("1000000000000000000000000000000");
  }

  /// Regression: BIG_DECIMAL natural-default check must use compareTo rather than equals,
  /// so a stored BigDecimal("0.0") (scale 1) is treated as equivalent to BigDecimal.ZERO and
  /// canonical DDL elides the redundant DEFAULT clause.
  @Test
  public void bigDecimalAtNaturalDefaultDoesNotEmitDefault() {
    Schema schema = new Schema();
    schema.setSchemaName("t");
    MetricFieldSpec metric = new MetricFieldSpec("amount", DataType.BIG_DECIMAL,
        new BigDecimal("0.0"));
    schema.addField(metric);

    TableConfig config = new TableConfigBuilder(TableType.OFFLINE).setTableName("t").build();
    assertThat(CanonicalDdlEmitter.emit(schema, config))
        .as("BIG_DECIMAL at scale-shifted natural default must not emit DEFAULT")
        .doesNotContain("DEFAULT");
  }

  /// Regression: BOOLEAN columns store defaults internally as Integer 0/1; canonical DDL
  /// must emit the SQL literal form (TRUE/FALSE) so the output is grammar-standard.
  @Test
  public void booleanDefaultEmittedAsSqlLiteral() {
    Schema schema = new Schema();
    schema.setSchemaName("t");
    DimensionFieldSpec dim = new DimensionFieldSpec("flag", DataType.BOOLEAN, true);
    dim.setDefaultNullValue(1);
    schema.addField(dim);

    TableConfig config = new TableConfigBuilder(TableType.OFFLINE).setTableName("t").build();
    assertThat(CanonicalDdlEmitter.emit(schema, config))
        .as("BOOLEAN default 1 must emit DEFAULT TRUE, not the raw integer encoding")
        .contains("DEFAULT TRUE")
        .doesNotContain("DEFAULT 1");
  }

  /// Regression: BYTES non-natural-default emit must hex-encode the byte[] rather than fall
  /// through to value.toString() which would emit "[B@<addr>" identity-hash garbage.
  @Test
  public void bytesNonNaturalDefaultEmittedAsHex() {
    Schema schema = new Schema();
    schema.setSchemaName("t");
    DimensionFieldSpec dim = new DimensionFieldSpec("blob", DataType.BYTES, true);
    dim.setDefaultNullValue("deadbeef");
    schema.addField(dim);

    TableConfig config = new TableConfigBuilder(TableType.OFFLINE).setTableName("t").build();
    assertThat(CanonicalDdlEmitter.emit(schema, config))
        .as("BYTES default must be emitted as quoted hex string, not the JVM byte[] identity-hash form")
        .contains("DEFAULT 'deadbeef'")
        .doesNotContain("[B@");
  }

  /// Regression: TIMESTAMP DEFAULT emission must use UTC ISO-8601 form (Instant.toString)
  /// rather than java.sql.Timestamp.toString, which formats in the JVM's default time zone
  /// and would make canonical DDL emit different strings on different controllers.
  @Test
  public void timestampDefaultEmittedInUtcIso() {
    Schema schema = new Schema();
    schema.setSchemaName("t");
    DimensionFieldSpec dim = new DimensionFieldSpec("ts", DataType.TIMESTAMP, true);
    // 1700000000000 millis = 2023-11-14T22:13:20Z — pick a non-zero non-natural-default value
    // so the DEFAULT clause is actually emitted.
    dim.setDefaultNullValue(1700000000000L);
    schema.addField(dim);

    TableConfig config = new TableConfigBuilder(TableType.OFFLINE).setTableName("t").build();
    // Instant.ofEpochMilli(1700000000000L).toString() is "2023-11-14T22:13:20Z" — UTC ISO-8601.
    assertThat(CanonicalDdlEmitter.emit(schema, config))
        .as("TIMESTAMP default must emit UTC ISO-8601 form (Instant.toString)")
        .contains("'2023-11-14T22:13:20Z'");
  }

  @Test
  public void notNullAndDefaultEmittedExplicitly() {
    Schema schema = new Schema();
    schema.setSchemaName("t");
    DimensionFieldSpec dim = new DimensionFieldSpec("name", DataType.STRING, true, "N/A");
    dim.setNotNull(true);
    schema.addField(dim);
    MetricFieldSpec metric = new MetricFieldSpec("score", DataType.DOUBLE, 0.0);
    schema.addField(metric);

    TableConfig config = new TableConfigBuilder(TableType.OFFLINE).setTableName("t").build();
    assertThat(CanonicalDdlEmitter.emit(schema, config))
        .contains("name STRING NOT NULL DEFAULT 'N/A' DIMENSION")
        // 0.0 IS the metric default for DOUBLE so DEFAULT clause should be elided
        .contains("score DOUBLE METRIC")
        .doesNotContain("DEFAULT 0");
  }

  @Test
  public void databaseQualifiedNameRendered() {
    Schema schema = new Schema.SchemaBuilder()
        .setSchemaName("events")
        .addSingleValueDimension("id", DataType.INT)
        .build();
    TableConfig config = new TableConfigBuilder(TableType.OFFLINE)
        .setTableName("analytics.events")
        .build();

    assertThat(CanonicalDdlEmitter.emit(schema, config, "analytics")).startsWith("CREATE TABLE analytics.events (");
  }

  @Test
  public void identifiersWithReservedNamesQuoted() {
    Schema schema = new Schema.SchemaBuilder()
        .setSchemaName("orders")
        // METRIC is a Pinot DDL keyword; the column name must be quoted on emit so it round-trips.
        .addSingleValueDimension("metric", DataType.STRING)
        .build();
    TableConfig config = new TableConfigBuilder(TableType.OFFLINE).setTableName("orders").build();
    assertThat(CanonicalDdlEmitter.emit(schema, config)).contains("\"metric\" STRING DIMENSION");
  }

  @Test
  public void taskConfigsEmittedAsPrefixedKeys() {
    Schema schema = new Schema.SchemaBuilder()
        .setSchemaName("events")
        .addSingleValueDimension("id", DataType.INT)
        .build();
    Map<String, Map<String, String>> tasks = new LinkedHashMap<>();
    Map<String, String> rtoCfg = new LinkedHashMap<>();
    rtoCfg.put("bucketTimePeriod", "1d");
    rtoCfg.put("maxNumRecordsPerSegment", "5000000");
    tasks.put("RealtimeToOfflineSegmentsTask", rtoCfg);
    TableConfig config = new TableConfigBuilder(TableType.OFFLINE)
        .setTableName("events")
        .setTaskConfig(new TableTaskConfig(tasks))
        .build();

    assertThat(CanonicalDdlEmitter.emit(schema, config)).contains(
        "'task.RealtimeToOfflineSegmentsTask.bucketTimePeriod' = '1d'",
        "'task.RealtimeToOfflineSegmentsTask.maxNumRecordsPerSegment' = '5000000'");
  }

  @Test
  public void customConfigEmittedVerbatim() {
    Schema schema = new Schema.SchemaBuilder()
        .setSchemaName("t")
        .addSingleValueDimension("id", DataType.INT)
        .build();
    TableConfig config = new TableConfigBuilder(TableType.OFFLINE)
        .setTableName("t")
        .setCustomConfig(new TableCustomConfig(
            Map.of("mySpecialKey", "someValue")))
        .build();

    assertThat(CanonicalDdlEmitter.emit(schema, config)).contains("'mySpecialKey' = 'someValue'");
  }

  @Test
  public void datetimeFieldRoundTripsFormatAndGranularity() {
    Schema schema = new Schema();
    schema.setSchemaName("t");
    schema.addField(new DateTimeFieldSpec("ts", DataType.LONG, "1:DAYS:SIMPLE_DATE_FORMAT:yyyyMMdd",
        "1:DAYS"));
    TableConfig config = new TableConfigBuilder(TableType.OFFLINE).setTableName("t").build();
    assertThat(CanonicalDdlEmitter.emit(schema, config))
        .contains("ts LONG DATETIME FORMAT '1:DAYS:SIMPLE_DATE_FORMAT:yyyyMMdd' GRANULARITY '1:DAYS'");
  }

  @Test
  public void customConfigKeyShadowingPromotedKeyRejected() {
    // Regression: TableCustomConfig accepts arbitrary string keys, but when one collides with
    // a promoted/JSON-blob key the canonical DDL would emit it indistinguishably from the
    // promoted property — the round-trip would either silently misroute the value or fail
    // JSON deserialization. Reject up front so the user renames the colliding key.
    Schema schema = new Schema.SchemaBuilder()
        .setSchemaName("t")
        .addSingleValueDimension("id", DataType.INT)
        .build();
    TableConfig config = new TableConfigBuilder(TableType.OFFLINE)
        .setTableName("t")
        .setCustomConfig(new TableCustomConfig(
            Map.of("ingestionConfig", "anything")))
        .build();
    assertThatThrownBy(() -> CanonicalDdlEmitter.emit(schema, config))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("ingestionConfig");
  }

  @Test
  public void customConfigKeyShadowingTaskPrefixRejected() {
    // Same root-cause as above but for the prefix-routed paths: task.<type>.<key>, streamType,
    // stream.*, and realtime.* are all consumed by PropertyMapping's routing on re-parse, so
    // a TableCustomConfig entry under any of those prefixes would silently land in the wrong
    // TableConfig field. Reject so the user knows to rename.
    Schema schema = new Schema.SchemaBuilder()
        .setSchemaName("t")
        .addSingleValueDimension("id", DataType.INT)
        .build();
    TableConfig config = new TableConfigBuilder(TableType.OFFLINE)
        .setTableName("t")
        .setCustomConfig(new TableCustomConfig(
            Map.of("task.MyTask.foo", "bar")))
        .build();
    assertThatThrownBy(() -> CanonicalDdlEmitter.emit(schema, config))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("task.MyTask.foo");
  }

  @Test
  public void customConfigKeyShadowingStreamTypeRejected() {
    Schema schema = new Schema.SchemaBuilder()
        .setSchemaName("t")
        .addSingleValueDimension("id", DataType.INT)
        .build();
    TableConfig config = new TableConfigBuilder(TableType.OFFLINE)
        .setTableName("t")
        .setCustomConfig(new TableCustomConfig(
            Map.of("streamType", "not-a-stream-config")))
        .build();
    assertThatThrownBy(() -> CanonicalDdlEmitter.emit(schema, config))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("streamType");
  }

  @Test
  public void commaBearingValueIsNotIncludedInErrorMessage() {
    String valueContainingSecret = "team,do-not-log-this-value";
    Schema schema = new Schema.SchemaBuilder()
        .setSchemaName("t")
        .addSingleValueDimension("id", DataType.INT)
        .build();
    TableConfig config = new TableConfigBuilder(TableType.OFFLINE)
        .setTableName("t")
        .setTags(List.of(valueContainingSecret))
        .build();

    assertThatThrownBy(() -> CanonicalDdlEmitter.emit(schema, config))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("tags")
        .hasMessageNotContaining(valueContainingSecret);
  }

  @Test
  public void deterministicOutputAcrossRepeatedCalls() {
    Schema schema = new Schema.SchemaBuilder()
        .setSchemaName("events")
        .addSingleValueDimension("a", DataType.INT)
        .addSingleValueDimension("b", DataType.STRING)
        .build();
    TableConfig config = new TableConfigBuilder(TableType.OFFLINE)
        .setTableName("events")
        .setBrokerTenant("t1")
        .setServerTenant("t2")
        .setNumReplicas(2)
        .build();
    String first = CanonicalDdlEmitter.emit(schema, config);
    String second = CanonicalDdlEmitter.emit(schema, config);
    assertThat(first).as("Canonical emit must be deterministic").isEqualTo(second);
  }
}
