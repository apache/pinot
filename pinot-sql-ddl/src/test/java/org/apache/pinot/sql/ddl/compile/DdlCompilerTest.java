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
package org.apache.pinot.sql.ddl.compile;

import java.util.Map;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.DateTimeFieldSpec;
import org.apache.pinot.spi.data.DimensionFieldSpec;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.MetricFieldSpec;
import org.apache.pinot.spi.data.Schema;
import org.testng.annotations.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;


/// End-to-end compiler tests: SQL → CompiledDdl → Schema + TableConfig.
public class DdlCompilerTest {

  // -------------------------------------------------------------------------------------------
  // CREATE TABLE: schema mapping
  // -------------------------------------------------------------------------------------------

  @Test
  public void offlineMinimal() {
    CompiledCreateTable c = compileCreate(
        "CREATE TABLE events (id INT, name STRING) TABLE_TYPE = OFFLINE");
    assertThat(c.getTableConfig().getTableType()).isEqualTo(TableType.OFFLINE);
    // TableConfig auto-appends the type suffix; schema name retains the bare table name.
    assertThat(c.getTableConfig().getTableName()).isEqualTo("events_OFFLINE");
    assertThat(c.getSchema().getSchemaName()).isEqualTo("events");
    assertThat(c.getSchema().getDimensionNames().size()).isEqualTo(2);
    // Default replication is "1" from TableConfigBuilder.
    assertThat(c.getTableConfig().getValidationConfig().getReplication()).isEqualTo("1");
  }

  @Test
  public void databaseQualifiedNamePreservedInTableConfig() {
    CompiledCreateTable c = compileCreate(
        "CREATE TABLE analytics.events (id INT) TABLE_TYPE = OFFLINE");
    assertThat(c.getDatabaseName()).isEqualTo("analytics");
    assertThat(c.getTableConfig().getTableName()).isEqualTo("analytics.events_OFFLINE");
    // Schema name is the bare raw name; database scoping is on the table side.
    assertThat(c.getSchema().getSchemaName()).isEqualTo("events");
  }

  @Test
  public void columnRolesProduceCorrectFieldSpecs() {
    CompiledCreateTable c = compileCreate(
        "CREATE TABLE t ("
            + "  d1 STRING DIMENSION,"
            + "  m1 LONG METRIC,"
            + "  ts TIMESTAMP DATETIME FORMAT '1:MILLISECONDS:TIMESTAMP' GRANULARITY '1:MILLISECONDS'"
            + ") TABLE_TYPE = OFFLINE");

    Schema s = c.getSchema();
    FieldSpec d1 = s.getFieldSpecFor("d1");
    FieldSpec m1 = s.getFieldSpecFor("m1");
    FieldSpec ts = s.getFieldSpecFor("ts");
    assertThat(d1 instanceof DimensionFieldSpec).isTrue();
    assertThat(m1 instanceof MetricFieldSpec).isTrue();
    assertThat(ts instanceof DateTimeFieldSpec).isTrue();
    // DateTimeFieldSpec normalizes the format string to "TIMESTAMP" when the column
    // data type is TIMESTAMP, regardless of the user-supplied format. See
    // DateTimeFieldSpec#setFormat — the format is implicit in the data type.
    assertThat(((DateTimeFieldSpec) ts).getFormat()).isEqualTo("TIMESTAMP");
    assertThat(((DateTimeFieldSpec) ts).getGranularity()).isEqualTo("1:MILLISECONDS");
  }

  @Test
  public void unspecifiedRoleDefaultsToDimension() {
    CompiledCreateTable c = compileCreate(
        "CREATE TABLE t (id INT, name STRING) TABLE_TYPE = OFFLINE");
    assertThat(c.getSchema().getFieldSpecFor("id") instanceof DimensionFieldSpec).isTrue();
    assertThat(c.getSchema().getFieldSpecFor("name") instanceof DimensionFieldSpec).isTrue();
  }

  @Test
  public void notNullSetsFieldSpecFlag() {
    CompiledCreateTable c = compileCreate(
        "CREATE TABLE t (id INT NOT NULL) TABLE_TYPE = OFFLINE");
    assertThat(c.getSchema().getFieldSpecFor("id").isNotNull()).isTrue();
  }

  @Test
  public void dataTypeMappingCoversCommonTypes() {
    CompiledCreateTable c = compileCreate(
        "CREATE TABLE t ("
            + "  c_int INT,"
            + "  c_bigint BIGINT,"
            + "  c_long LONG,"
            + "  c_float FLOAT,"
            + "  c_double DOUBLE,"
            + "  c_decimal DECIMAL,"
            + "  c_bool BOOLEAN,"
            + "  c_str STRING,"
            + "  c_var VARCHAR,"
            + "  c_bin BYTES,"
            + "  c_ts TIMESTAMP"
            + ") TABLE_TYPE = OFFLINE");
    Schema s = c.getSchema();
    assertThat(s.getFieldSpecFor("c_int").getDataType()).isEqualTo(DataType.INT);
    assertThat(s.getFieldSpecFor("c_bigint").getDataType()).isEqualTo(DataType.LONG);
    assertThat(s.getFieldSpecFor("c_long").getDataType()).isEqualTo(DataType.LONG);
    assertThat(s.getFieldSpecFor("c_float").getDataType()).isEqualTo(DataType.FLOAT);
    assertThat(s.getFieldSpecFor("c_double").getDataType()).isEqualTo(DataType.DOUBLE);
    assertThat(s.getFieldSpecFor("c_decimal").getDataType()).isEqualTo(DataType.BIG_DECIMAL);
    assertThat(s.getFieldSpecFor("c_bool").getDataType()).isEqualTo(DataType.BOOLEAN);
    assertThat(s.getFieldSpecFor("c_str").getDataType()).isEqualTo(DataType.STRING);
    assertThat(s.getFieldSpecFor("c_var").getDataType()).isEqualTo(DataType.STRING);
    assertThat(s.getFieldSpecFor("c_bin").getDataType()).isEqualTo(DataType.BYTES);
    assertThat(s.getFieldSpecFor("c_ts").getDataType()).isEqualTo(DataType.TIMESTAMP);
  }

  // -------------------------------------------------------------------------------------------
  // CREATE TABLE: property mapping
  // -------------------------------------------------------------------------------------------

  @Test
  public void promotedPropertiesMapToTableConfigFields() {
    CompiledCreateTable c = compileCreate(
        "CREATE TABLE events ("
            + "  ts LONG DATETIME FORMAT '1:MILLISECONDS:EPOCH' GRANULARITY '1:MILLISECONDS'"
            + ") TABLE_TYPE = OFFLINE PROPERTIES ("
            + "  'replication' = '3',"
            + "  'retentionTimeUnit' = 'DAYS',"
            + "  'retentionTimeValue' = '30',"
            + "  'brokerTenant' = 'tenantA',"
            + "  'serverTenant' = 'tenantB',"
            + "  'timeColumnName' = 'ts',"
            + "  'sortedColumn' = 'ts'"
            + ")");
    TableConfig cfg = c.getTableConfig();
    assertThat(cfg.getValidationConfig().getReplication()).isEqualTo("3");
    assertThat(cfg.getValidationConfig().getRetentionTimeUnit()).isEqualTo("DAYS");
    assertThat(cfg.getValidationConfig().getRetentionTimeValue()).isEqualTo("30");
    assertThat(cfg.getValidationConfig().getTimeColumnName()).isEqualTo("ts");
    assertThat(cfg.getTenantConfig().getBroker()).isEqualTo("tenantA");
    assertThat(cfg.getTenantConfig().getServer()).isEqualTo("tenantB");
    assertThat(cfg.getIndexingConfig().getSortedColumn().get(0)).isEqualTo("ts");
  }

  @Test
  public void streamPropertiesRoutedToStreamConfigsForRealtime() {
    CompiledCreateTable c = compileCreate(
        "CREATE TABLE events ("
            + "  ts LONG DATETIME FORMAT '1:MILLISECONDS:EPOCH' GRANULARITY '1:MILLISECONDS'"
            + ") TABLE_TYPE = REALTIME PROPERTIES ("
            + "  'timeColumnName' = 'ts',"
            + "  'streamtype' = 'kafka',"
            + "  'stream.kafka.topic.name' = 'orders',"
            + "  'stream.kafka.consumer.factory.class.name' = 'KafkaConsumerFactory',"
            + "  'realtime.segment.flush.threshold.rows' = '500000'"
            + ")");
    Map<String, String> stream = c.getTableConfig().getIndexingConfig().getStreamConfigs();
    assertThat(stream).isNotNull();
    // "streamType", "stream.*", and "realtime.*" route to streamConfigs because that is where
    // Pinot actually reads them; routing elsewhere would make them silently inert.
    assertThat(stream.get("streamType")).isEqualTo("kafka");
    assertThat(stream.containsKey("streamtype")).isFalse();
    assertThat(stream.get("stream.kafka.topic.name")).isEqualTo("orders");
    assertThat(stream.get("stream.kafka.consumer.factory.class.name")).isEqualTo("KafkaConsumerFactory");
    assertThat(stream.get("realtime.segment.flush.threshold.rows")).isEqualTo("500000");
  }

  @Test
  public void realtimePropertyOnOfflineTableRejected() {
    assertThatExceptionOfType(DdlCompilationException.class)
        .isThrownBy(() -> compileCreate(
            "CREATE TABLE t (id INT) TABLE_TYPE = OFFLINE PROPERTIES ("
                + "  'realtime.segment.flush.threshold.rows' = '500000')"));
  }

  @Test
  public void stringDefaultDoesNotLeakSqlQuotes() {
    // Regression for a bug where DEFAULT 'foo' produced a defaultNullValue of "'foo'" (with
    // surrounding quotes) because we were calling SqlNode.toString() instead of
    // SqlLiteral.getValue().toString(). The latter strips the SQL-wire quoting.
    CompiledCreateTable c = compileCreate(
        "CREATE TABLE t (s STRING DEFAULT 'unknown') TABLE_TYPE = OFFLINE");
    Object defaultValue = c.getSchema().getFieldSpecFor("s").getDefaultNullValue();
    assertThat(defaultValue).isEqualTo("unknown");
  }

  /// TABLE_TYPE parsing is case-insensitive (parseTableType uses equalsIgnoreCase), but the
  /// compiled TableConfig always stores the canonical uppercase form. Lock in the
  /// lowercase-input → uppercase-output behavior so a future grammar tightening cannot silently
  /// regress to case-sensitive matching.
  @Test
  public void lowercaseTableTypeAcceptedAndCanonicalized() {
    CompiledCreateTable lowerCase = compileCreate(
        "CREATE TABLE t (id INT) TABLE_TYPE = offline");
    assertThat(lowerCase.getTableConfig().getTableType()).isEqualTo(TableType.OFFLINE);

    CompiledCreateTable mixedCase = compileCreate(
        "CREATE TABLE t (id INT) TABLE_TYPE = ReAlTiMe");
    assertThat(mixedCase.getTableConfig().getTableType()).isEqualTo(TableType.REALTIME);
  }

  /// DEFAULT literals must be compatible with the column's declared data type. Non-numeric
  /// defaults on numeric columns must be rejected at compile time with a clear error rather
  /// than failing at first ingestion with a downstream-layer error.
  @Test
  public void defaultLiteralWrongTypeRejected() {
    DdlCompilationException ex = assertThatExceptionOfType(DdlCompilationException.class)
        .isThrownBy(() -> compileCreate(
            "CREATE TABLE t (id INT DEFAULT 'abc') TABLE_TYPE = OFFLINE"))
        .actual();
    assertThat(ex.getMessage() != null && ex.getMessage().contains("'abc'"))
        .as("expected error to name the offending literal, got: " + ex.getMessage())
        .isTrue();
    assertThat(ex.getMessage().contains("id")).as("expected error to name the column, got: " + ex.getMessage())
        .isTrue();
  }

  /// SMALLINT and TINYINT are explicitly rejected to keep the type contract narrow: silently
  /// widening to INT today would lock those DDLs into INT semantics if Pinot later adds
  /// INT8/INT16. Rejection at the boundary is reversible; silent promotion is not.
  @Test
  public void smallintTinyintRejectedExplicitly() {
    DdlCompilationException ex1 = assertThatExceptionOfType(DdlCompilationException.class)
        .isThrownBy(() -> compileCreate(
            "CREATE TABLE t (id SMALLINT) TABLE_TYPE = OFFLINE"))
        .actual();
    assertThat(ex1.getMessage() != null && ex1.getMessage().contains("SMALLINT"))
        .as("expected error to name SMALLINT, got: " + ex1.getMessage())
        .isTrue();
    DdlCompilationException ex2 = assertThatExceptionOfType(DdlCompilationException.class)
        .isThrownBy(() -> compileCreate(
            "CREATE TABLE t (id TINYINT) TABLE_TYPE = OFFLINE"))
        .actual();
    assertThat(ex2.getMessage() != null && ex2.getMessage().contains("TINYINT"))
        .as("expected error to name TINYINT, got: " + ex2.getMessage())
        .isTrue();
  }

  /// DEFAULT NULL is semantically meaningless for Pinot's "default null value" concept (the
  /// value used when the source row is null). A user writing it would get silently no-op
  /// behavior under the previous implementation; we now reject explicitly so the user sees a
  /// clear error and corrects their DDL.
  @Test
  public void defaultNullRejectedExplicitly() {
    DdlCompilationException ex = assertThatExceptionOfType(DdlCompilationException.class)
        .isThrownBy(() -> compileCreate(
            "CREATE TABLE t (id INT DEFAULT NULL) TABLE_TYPE = OFFLINE"))
        .actual();
    assertThat(ex.getMessage() != null && ex.getMessage().contains("DEFAULT NULL"))
        .as("expected error to name DEFAULT NULL, got: " + ex.getMessage())
        .isTrue();
  }

  @Test
  public void numericDefaultRoundTripsCorrectly() {
    CompiledCreateTable c = compileCreate(
        "CREATE TABLE t (m DOUBLE DEFAULT 0.0 METRIC) TABLE_TYPE = OFFLINE");
    Object defaultValue = c.getSchema().getFieldSpecFor("m").getDefaultNullValue();
    // FieldSpec coerces the string into the column's data type; the resulting value should be
    // numerically zero however it is represented.
    assertThat(((Number) defaultValue).doubleValue()).isEqualTo(0.0);
  }

  @Test
  public void taskPropertiesRoutedToTaskConfig() {
    CompiledCreateTable c = compileCreate(
        "CREATE TABLE t (id INT) TABLE_TYPE = OFFLINE PROPERTIES ("
            + "  'task.RealtimeToOfflineSegmentsTask.bucketTimePeriod' = '1d',"
            + "  'task.RealtimeToOfflineSegmentsTask.maxNumRecordsPerSegment' = '5000000',"
            + "  'task.SegmentRefreshTask.tableMaxNumTasks' = '5'"
            + ")");
    Map<String, Map<String, String>> tasks = c.getTableConfig().getTaskConfig().getTaskTypeConfigsMap();
    assertThat(tasks.size()).isEqualTo(2);
    assertThat(tasks.get("RealtimeToOfflineSegmentsTask").get("bucketTimePeriod")).isEqualTo("1d");
    assertThat(tasks.get("RealtimeToOfflineSegmentsTask").get("maxNumRecordsPerSegment")).isEqualTo("5000000");
    assertThat(tasks.get("SegmentRefreshTask").get("tableMaxNumTasks")).isEqualTo("5");
  }

  @Test
  public void unknownPropertiesPreservedInCustomConfig() {
    CompiledCreateTable c = compileCreate(
        "CREATE TABLE t (id INT) TABLE_TYPE = OFFLINE PROPERTIES ("
            + "  'mySpecialKey' = 'someValue',"
            + "  'org.example.flag' = 'true'"
            + ")");
    Map<String, String> custom = c.getTableConfig().getCustomConfig().getCustomConfigs();
    assertThat(custom).isNotNull();
    assertThat(custom.get("mySpecialKey")).isEqualTo("someValue");
    assertThat(custom.get("org.example.flag")).isEqualTo("true");
  }

  /// `isMaterializedView` is identity (decides which CREATE statement to use), not a
  /// PROPERTY. Routing it via CREATE TABLE PROPERTIES would either land in a config that the
  /// SPI invariant `TableConfigUtils.validateMaterializedViewInvariants` rejects at addTable
  /// time (flag=true with no MaterializedViewTask body) or silently no-op (flag=false is the
  /// default). Reject up front so the operator gets a clear pointer to the dedicated
  /// `CREATE MATERIALIZED VIEW` DDL form. Identity-source is the canonical
  /// `TableConfig#isMaterializedView` flag introduced in PR #18564.
  @Test
  public void isMaterializedViewPropertyRejectedOnCreateTable() {
    DdlCompilationException ex = assertThatExceptionOfType(DdlCompilationException.class)
        .isThrownBy(() -> compileCreate(
            "CREATE TABLE t (id INT) TABLE_TYPE = OFFLINE PROPERTIES ("
                + "  'isMaterializedView' = 'true'"
                + ")"))
        .actual();
    assertThat(ex.getMessage() != null && ex.getMessage().contains("isMaterializedView"))
        .as("expected error to name the offending property, got: " + ex.getMessage())
        .isTrue();
    assertThat(ex.getMessage().contains("CREATE MATERIALIZED VIEW"))
        .as("expected error to point at the dedicated MV DDL form, got: " + ex.getMessage())
        .isTrue();
  }

  /// Case-insensitive variant of the above — the property routing is case-insensitive
  /// throughout, so the rejection must be too. Without this we would reject only the
  /// camelCase form and silently accept the lower-cased one (the latter would then route
  /// through the same handler but be matched at the switch level via `lowerKey`).
  @Test
  public void isMaterializedViewPropertyRejectedCaseInsensitive() {
    DdlCompilationException ex = assertThatExceptionOfType(DdlCompilationException.class)
        .isThrownBy(() -> compileCreate(
            "CREATE TABLE t (id INT) TABLE_TYPE = OFFLINE PROPERTIES ("
                + "  'ISMATERIALIZEDVIEW' = 'false'"
                + ")"))
        .actual();
    assertThat(ex.getMessage() != null && ex.getMessage().contains("isMaterializedView"))
        .as("expected error to canonicalise the key in its message, got: " + ex.getMessage())
        .isTrue();
  }

  // -------------------------------------------------------------------------------------------
  // CREATE TABLE: validation
  // -------------------------------------------------------------------------------------------

  @Test
  public void timeColumnMustReferenceDatetimeField() {
    DdlCompilationException e = assertThatExceptionOfType(DdlCompilationException.class)
        .isThrownBy(() -> compileCreate(
            "CREATE TABLE t (id INT) TABLE_TYPE = OFFLINE PROPERTIES ('timeColumnName' = 'id')"))
        .actual();
    assertThat(e.getMessage().contains("DATETIME")).as(e.getMessage()).isTrue();
  }

  @Test
  public void timeColumnMustExist() {
    DdlCompilationException e = assertThatExceptionOfType(DdlCompilationException.class)
        .isThrownBy(() -> compileCreate(
            "CREATE TABLE t (id INT) TABLE_TYPE = OFFLINE PROPERTIES ('timeColumnName' = 'missing')"))
        .actual();
    assertThat(e.getMessage().contains("missing")).as(e.getMessage()).isTrue();
  }

  @Test
  public void duplicateColumnRejected() {
    assertThatExceptionOfType(DdlCompilationException.class)
        .isThrownBy(() -> compileCreate(
            "CREATE TABLE t (id INT, ID STRING) TABLE_TYPE = OFFLINE"));
  }

  @Test
  public void duplicatePropertyRejected() {
    assertThatExceptionOfType(DdlCompilationException.class)
        .isThrownBy(() -> compileCreate(
            "CREATE TABLE t (id INT) TABLE_TYPE = OFFLINE PROPERTIES ("
                + "  'replication' = '3', 'replication' = '4')"));
  }

  @Test
  public void queryOptionsRejected() {
    DdlCompilationException setOption = assertThatExceptionOfType(DdlCompilationException.class)
        .isThrownBy(() -> DdlCompiler.compile(
            "SET timeoutMs = '1'; CREATE TABLE t (id INT) TABLE_TYPE = OFFLINE"))
        .actual();
    assertThat(setOption.getMessage().contains("query options")).as(setOption.getMessage()).isTrue();

    DdlCompilationException legacyOption = assertThatExceptionOfType(DdlCompilationException.class)
        .isThrownBy(() -> DdlCompiler.compile(
            "CREATE TABLE t (id INT) TABLE_TYPE = OFFLINE OPTION(timeoutMs = '1')"))
        .actual();
    assertThat(legacyOption.getMessage().contains("query options")).as(legacyOption.getMessage()).isTrue();
  }

  @Test
  public void metricRoleRequiresMetricCompatibleType() {
    DdlCompilationException e = assertThatExceptionOfType(DdlCompilationException.class)
        .isThrownBy(() -> compileCreate(
            "CREATE TABLE t (s STRING METRIC) TABLE_TYPE = OFFLINE"))
        .actual();
    assertThat(e.getMessage().contains("metric-compatible")).as(e.getMessage()).isTrue();
  }

  @Test
  public void bytesMetricRoleIsAccepted() {
    CompiledCreateTable c = compileCreate("CREATE TABLE t (digest BYTES METRIC) TABLE_TYPE = OFFLINE");
    assertThat(c.getSchema().getFieldSpecFor("digest") instanceof MetricFieldSpec).isTrue();
    assertThat(c.getSchema().getFieldSpecFor("digest").getDataType()).isEqualTo(DataType.BYTES);
  }

  @Test
  public void reservedTableTypePropertyRejected() {
    assertThatExceptionOfType(DdlCompilationException.class)
        .isThrownBy(() -> compileCreate(
            "CREATE TABLE t (id INT) TABLE_TYPE = OFFLINE PROPERTIES ('tableType' = 'OFFLINE')"));
  }

  @Test
  public void streamPropertyOnOfflineTableRejected() {
    assertThatExceptionOfType(DdlCompilationException.class)
        .isThrownBy(() -> compileCreate(
            "CREATE TABLE t (id INT) TABLE_TYPE = OFFLINE PROPERTIES ("
                + "  'stream.kafka.topic.name' = 'orders')"));
  }

  @Test
  public void streamTypePropertyOnOfflineTableRejected() {
    assertThatExceptionOfType(DdlCompilationException.class)
        .isThrownBy(() -> compileCreate(
            "CREATE TABLE t (id INT) TABLE_TYPE = OFFLINE PROPERTIES ('streamType' = 'kafka')"));
  }

  @Test
  public void invalidTaskPropertyShapeRejected() {
    assertThatExceptionOfType(DdlCompilationException.class)
        .isThrownBy(() -> compileCreate(
            "CREATE TABLE t (id INT) TABLE_TYPE = OFFLINE PROPERTIES ('task.foo' = 'bar')"));
  }

  @Test
  public void replicationMustBeInteger() {
    assertThatExceptionOfType(DdlCompilationException.class)
        .isThrownBy(() -> compileCreate(
            "CREATE TABLE t (id INT) TABLE_TYPE = OFFLINE PROPERTIES ('replication' = 'abc')"));
  }

  @Test
  public void realtimeWithoutTimeColumnEmitsWarning() {
    CompiledCreateTable c = compileCreate(
        "CREATE TABLE t (id INT) TABLE_TYPE = REALTIME");
    assertThat(c.getWarnings().isEmpty()).isFalse();
    assertThat(c.getWarnings().stream().anyMatch(w -> w.contains("timeColumnName")))
        .as("Expected timeColumnName warning, got: " + c.getWarnings())
        .isTrue();
  }

  // -------------------------------------------------------------------------------------------
  // DROP TABLE
  // -------------------------------------------------------------------------------------------

  @Test
  public void compileDropMinimal() {
    CompiledDdl c = DdlCompiler.compile("DROP TABLE events");
    assertThat(c.getOperation()).isEqualTo(DdlOperation.DROP_TABLE);
    CompiledDropTable d = (CompiledDropTable) c;
    assertThat(d.getRawTableName()).isEqualTo("events");
    assertThat(d.isIfExists()).isFalse();
    assertThat(d.getTableType()).isNull();
  }

  @Test
  public void compileDropIfExistsWithType() {
    CompiledDropTable d = (CompiledDropTable) DdlCompiler.compile(
        "DROP TABLE IF EXISTS analytics.events TYPE OFFLINE");
    assertThat(d.getDatabaseName()).isEqualTo("analytics");
    assertThat(d.getRawTableName()).isEqualTo("events");
    assertThat(d.isIfExists()).isTrue();
    assertThat(d.getTableType()).isEqualTo(TableType.OFFLINE);
  }

  // -------------------------------------------------------------------------------------------
  // PRIMARY KEY
  // -------------------------------------------------------------------------------------------

  @Test
  public void primaryKeyClauseSetsSchemaField() {
    CompiledCreateTable c = compileCreate(
        "CREATE TABLE upsertTbl (id INT, val STRING) PRIMARY KEY (id) TABLE_TYPE = REALTIME");
    assertThat(c.getSchema().getPrimaryKeyColumns()).isNotNull();
    assertThat(c.getSchema().getPrimaryKeyColumns().size()).isEqualTo(1);
    assertThat(c.getSchema().getPrimaryKeyColumns().get(0)).isEqualTo("id");
  }

  @Test
  public void compositePrimaryKeyPreservesOrder() {
    CompiledCreateTable c = compileCreate(
        "CREATE TABLE t (a INT, b STRING, c LONG) PRIMARY KEY (b, a) TABLE_TYPE = OFFLINE");
    assertThat(c.getSchema().getPrimaryKeyColumns().size()).isEqualTo(2);
    assertThat(c.getSchema().getPrimaryKeyColumns().get(0)).isEqualTo("b");
    assertThat(c.getSchema().getPrimaryKeyColumns().get(1)).isEqualTo("a");
  }

  @Test
  public void noPrimaryKeyClauseLeavesPrimaryKeyColumnsNull() {
    CompiledCreateTable c = compileCreate(
        "CREATE TABLE t (id INT) TABLE_TYPE = OFFLINE");
    assertThat(c.getSchema().getPrimaryKeyColumns()).isNull();
  }

  @Test
  public void primaryKeyReferencingUnknownColumnThrows() {
    assertThatExceptionOfType(DdlCompilationException.class)
        .isThrownBy(() -> compileCreate(
            "CREATE TABLE t (id INT) PRIMARY KEY (nonexistent) TABLE_TYPE = OFFLINE"));
  }

  @Test
  public void replicasPerPartitionPropertyApplied() {
    CompiledCreateTable c = compileCreate(
        "CREATE TABLE t (id INT) TABLE_TYPE = REALTIME PROPERTIES ("
            + "  'replicasPerPartition' = '3')");
    assertThat(c.getTableConfig().getValidationConfig().getReplicasPerPartition()).isEqualTo("3");
  }

  // -------------------------------------------------------------------------------------------
  // SHOW TABLES
  // -------------------------------------------------------------------------------------------

  @Test
  public void compileShowDefault() {
    CompiledShowTables s = (CompiledShowTables) DdlCompiler.compile("SHOW TABLES");
    assertThat(s.getDatabaseName()).isNull();
  }

  @Test
  public void compileShowFromDatabase() {
    CompiledShowTables s = (CompiledShowTables) DdlCompiler.compile("SHOW TABLES FROM analytics");
    assertThat(s.getDatabaseName()).isEqualTo("analytics");
  }

  // -------------------------------------------------------------------------------------------
  // SHOW MATERIALIZED VIEWS
  //
  // Compile-layer mirror of SHOW TABLES. The controller is responsible for the actual MV
  // filtering against TableConfig#isMaterializedView; here we only verify the compile result
  // carries the right operation discriminator and the database scope is plumbed through
  // (null when omitted, explicit string when `FROM db` is given).
  // -------------------------------------------------------------------------------------------

  @Test
  public void compileShowMaterializedViewsDefault() {
    CompiledShowMaterializedViews s = (CompiledShowMaterializedViews) DdlCompiler.compile(
        "SHOW MATERIALIZED VIEWS");
    assertThat(s.getDatabaseName())
        .as("Database must remain null when omitted so the controller falls back to the Database "
            + "header rather than substituting a default at compile time.")
        .isNull();
    assertThat(s.getOperation()).isEqualTo(DdlOperation.SHOW_MATERIALIZED_VIEWS);
  }

  @Test
  public void compileShowMaterializedViewsFromDatabase() {
    CompiledShowMaterializedViews s = (CompiledShowMaterializedViews) DdlCompiler.compile(
        "SHOW MATERIALIZED VIEWS FROM analytics");
    assertThat(s.getDatabaseName()).isEqualTo("analytics");
    assertThat(s.getOperation()).isEqualTo(DdlOperation.SHOW_MATERIALIZED_VIEWS);
  }

  // -------------------------------------------------------------------------------------------
  // DECIMAL precision warning
  // -------------------------------------------------------------------------------------------

  @Test
  public void decimalWithPrecisionScaleEmitsWarning() {
    CompiledCreateTable c = compileCreate("CREATE TABLE t (price DECIMAL(10,2)) TABLE_TYPE = OFFLINE");
    assertThat(c.getWarnings().stream().anyMatch(w -> w.contains("DECIMAL")))
        .as("Expected DECIMAL precision warning, got: " + c.getWarnings())
        .isTrue();
  }

  @Test
  public void decimalWithoutPrecisionEmitsNoWarning() {
    CompiledCreateTable c = compileCreate("CREATE TABLE t (price DECIMAL) TABLE_TYPE = OFFLINE");
    assertThat(c.getWarnings().stream().noneMatch(w -> w.contains("DECIMAL")))
        .as("Unexpected DECIMAL warning for bare DECIMAL: " + c.getWarnings())
        .isTrue();
  }

  // -------------------------------------------------------------------------------------------
  // Helpers
  // -------------------------------------------------------------------------------------------

  private static CompiledCreateTable compileCreate(String sql) {
    CompiledDdl c = DdlCompiler.compile(sql);
    assertThat(c.getOperation()).isEqualTo(DdlOperation.CREATE_TABLE);
    return (CompiledCreateTable) c;
  }
}
