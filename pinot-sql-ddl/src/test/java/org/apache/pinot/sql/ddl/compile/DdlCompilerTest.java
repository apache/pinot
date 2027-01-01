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
import org.assertj.core.api.AbstractThrowableAssert;
import org.testng.annotations.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;


/// End-to-end compiler tests: SQL → CompiledDdl → Schema + TableConfig.
public class DdlCompilerTest {

  @Test
  public void createTableLikeCompilesWithoutSourceCatalog() {
    CompiledCreateTableLike result = (CompiledCreateTableLike) DdlCompiler.compile(
        "CREATE TABLE new_table LIKE old_table", DdlCompileContext.STATELESS);
    assertEquals(result.getOperation(), DdlOperation.CREATE_TABLE_LIKE);
    assertEquals(result.getRawTableName(), "new_table");
    assertEquals(result.getSourceRawTableName(), "old_table");
    assertNull(result.getDatabaseName());
    assertNull(result.getSourceDatabaseName());
    assertNull(result.getTableType());
    assertFalse(result.isIfNotExists());
  }

  @Test
  public void createTableLikePreservesIndependentQualifiedNamesAndSelection() {
    CompiledCreateTableLike result = (CompiledCreateTableLike) DdlCompiler.compile(
        "CREATE TABLE IF NOT EXISTS \"Destination\".\"NewTable\" "
            + "LIKE \"Source\".\"OldTable\" TYPE REALTIME", DdlCompileContext.STATELESS);
    assertEquals(result.getDatabaseName(), "Destination");
    assertEquals(result.getRawTableName(), "NewTable");
    assertEquals(result.getSourceDatabaseName(), "Source");
    assertEquals(result.getSourceRawTableName(), "OldTable");
    assertEquals(result.getTableType(), TableType.REALTIME);
    assertTrue(result.isIfNotExists());
  }

  @Test
  public void createTableLikeDoesNotDefaultEitherDatabaseFromTheOtherReference() {
    CompiledCreateTableLike qualifiedTarget = (CompiledCreateTableLike) DdlCompiler.compile(
        "CREATE TABLE destination.new_table LIKE old_table TYPE OFFLINE", DdlCompileContext.STATELESS);
    assertEquals(qualifiedTarget.getDatabaseName(), "destination");
    assertNull(qualifiedTarget.getSourceDatabaseName());
    assertEquals(qualifiedTarget.getTableType(), TableType.OFFLINE);

    CompiledCreateTableLike qualifiedSource = (CompiledCreateTableLike) DdlCompiler.compile(
        "CREATE TABLE new_table LIKE source.old_table", DdlCompileContext.STATELESS);
    assertNull(qualifiedSource.getDatabaseName());
    assertEquals(qualifiedSource.getSourceDatabaseName(), "source");
  }

  @Test
  public void createTableLikeRejectsCatalogQualifiedReferences() {
    expectThrows(DdlCompilationException.class,
        () -> DdlCompiler.compile("CREATE TABLE catalog.db.new_table LIKE old_table", DdlCompileContext.STATELESS));
    expectThrows(DdlCompilationException.class,
        () -> DdlCompiler.compile("CREATE TABLE new_table LIKE catalog.db.old_table", DdlCompileContext.STATELESS));
  }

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
    assertThat(c.getSchema().getDimensionNames()).hasSize(2);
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
    assertThat(s.getFieldSpecFor("d1")).isInstanceOf(DimensionFieldSpec.class);
    assertThat(s.getFieldSpecFor("m1")).isInstanceOf(MetricFieldSpec.class);
    assertThat(s.getFieldSpecFor("ts")).isInstanceOfSatisfying(DateTimeFieldSpec.class, ts -> {
      // DateTimeFieldSpec normalizes the format string to "TIMESTAMP" when the column
      // data type is TIMESTAMP, regardless of the user-supplied format. See
      // DateTimeFieldSpec#setFormat — the format is implicit in the data type.
      assertThat(ts.getFormat()).isEqualTo("TIMESTAMP");
      assertThat(ts.getGranularity()).isEqualTo("1:MILLISECONDS");
    });
  }

  @Test
  public void unspecifiedRoleDefaultsToDimension() {
    CompiledCreateTable c = compileCreate(
        "CREATE TABLE t (id INT, name STRING) TABLE_TYPE = OFFLINE");
    assertThat(c.getSchema().getFieldSpecFor("id")).isInstanceOf(DimensionFieldSpec.class);
    assertThat(c.getSchema().getFieldSpecFor("name")).isInstanceOf(DimensionFieldSpec.class);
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
    assertThat(cfg.getIndexingConfig().getSortedColumn()).first().isEqualTo("ts");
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
    // "streamType", "stream.*", and "realtime.*" route to streamConfigs because that is where
    // Pinot actually reads them; routing elsewhere would make them silently inert.
    assertThat(stream)
        .containsEntry("streamType", "kafka")
        .doesNotContainKey("streamtype")
        .containsEntry("stream.kafka.topic.name", "orders")
        .containsEntry("stream.kafka.consumer.factory.class.name", "KafkaConsumerFactory")
        .containsEntry("realtime.segment.flush.threshold.rows", "500000");
  }

  @Test
  public void realtimePropertyOnOfflineTableRejected() {
    assertCreateRejected(
        "CREATE TABLE t (id INT) TABLE_TYPE = OFFLINE PROPERTIES ("
            + "  'realtime.segment.flush.threshold.rows' = '500000')");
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
    assertCreateRejected("CREATE TABLE t (id INT DEFAULT 'abc') TABLE_TYPE = OFFLINE")
        .hasMessageContainingAll("'abc'", "id");
  }

  /// SMALLINT and TINYINT are explicitly rejected to keep the type contract narrow: silently
  /// widening to INT today would lock those DDLs into INT semantics if Pinot later adds
  /// INT8/INT16. Rejection at the boundary is reversible; silent promotion is not.
  @Test
  public void smallintTinyintRejectedExplicitly() {
    assertCreateRejected("CREATE TABLE t (id SMALLINT) TABLE_TYPE = OFFLINE")
        .hasMessageContaining("SMALLINT");
    assertCreateRejected("CREATE TABLE t (id TINYINT) TABLE_TYPE = OFFLINE")
        .hasMessageContaining("TINYINT");
  }

  /// DEFAULT NULL is semantically meaningless for Pinot's "default null value" concept (the
  /// value used when the source row is null). A user writing it would get silently no-op
  /// behavior under the previous implementation; we now reject explicitly so the user sees a
  /// clear error and corrects their DDL.
  @Test
  public void defaultNullRejectedExplicitly() {
    assertCreateRejected("CREATE TABLE t (id INT DEFAULT NULL) TABLE_TYPE = OFFLINE")
        .hasMessageContaining("DEFAULT NULL");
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
    assertThat(tasks).containsOnlyKeys("RealtimeToOfflineSegmentsTask", "SegmentRefreshTask");
    assertThat(tasks.get("RealtimeToOfflineSegmentsTask"))
        .containsEntry("bucketTimePeriod", "1d")
        .containsEntry("maxNumRecordsPerSegment", "5000000");
    assertThat(tasks.get("SegmentRefreshTask")).containsEntry("tableMaxNumTasks", "5");
  }

  @Test
  public void unknownPropertiesPreservedInCustomConfig() {
    CompiledCreateTable c = compileCreate(
        "CREATE TABLE t (id INT) TABLE_TYPE = OFFLINE PROPERTIES ("
            + "  'mySpecialKey' = 'someValue',"
            + "  'org.example.flag' = 'true'"
            + ")");
    assertThat(c.getTableConfig().getCustomConfig().getCustomConfigs())
        .containsEntry("mySpecialKey", "someValue")
        .containsEntry("org.example.flag", "true");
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
    assertCreateRejected(
        "CREATE TABLE t (id INT) TABLE_TYPE = OFFLINE PROPERTIES ("
            + "  'isMaterializedView' = 'true'"
            + ")")
        .hasMessageContainingAll("isMaterializedView", "CREATE MATERIALIZED VIEW");
  }

  /// Case-insensitive variant of the above — the property routing is case-insensitive
  /// throughout, so the rejection must be too. Without this we would reject only the
  /// camelCase form and silently accept the lower-cased one (the latter would then route
  /// through the same handler but be matched at the switch level via `lowerKey`).
  @Test
  public void isMaterializedViewPropertyRejectedCaseInsensitive() {
    assertCreateRejected(
        "CREATE TABLE t (id INT) TABLE_TYPE = OFFLINE PROPERTIES ("
            + "  'ISMATERIALIZEDVIEW' = 'false'"
            + ")")
        .hasMessageContaining("isMaterializedView");
  }

  // -------------------------------------------------------------------------------------------
  // CREATE TABLE: validation
  // -------------------------------------------------------------------------------------------

  @Test
  public void timeColumnMustReferenceDatetimeField() {
    assertCreateRejected("CREATE TABLE t (id INT) TABLE_TYPE = OFFLINE PROPERTIES ('timeColumnName' = 'id')")
        .hasMessageContaining("DATETIME");
  }

  @Test
  public void timeColumnMustExist() {
    assertCreateRejected("CREATE TABLE t (id INT) TABLE_TYPE = OFFLINE PROPERTIES ('timeColumnName' = 'missing')")
        .hasMessageContaining("missing");
  }

  @Test
  public void duplicateColumnRejected() {
    assertCreateRejected("CREATE TABLE t (id INT, ID STRING) TABLE_TYPE = OFFLINE");
  }

  @Test
  public void duplicatePropertyRejected() {
    assertCreateRejected(
        "CREATE TABLE t (id INT) TABLE_TYPE = OFFLINE PROPERTIES ("
            + "  'replication' = '3', 'replication' = '4')");
  }

  @Test
  public void queryOptionsRejected() {
    assertThatThrownBy(() -> DdlCompiler.compile(
        "SET timeoutMs = '1'; CREATE TABLE t (id INT) TABLE_TYPE = OFFLINE"))
        .isInstanceOf(DdlCompilationException.class)
        .hasMessageContaining("query options");

    assertThatThrownBy(() -> DdlCompiler.compile(
        "CREATE TABLE t (id INT) TABLE_TYPE = OFFLINE OPTION(timeoutMs = '1')"))
        .isInstanceOf(DdlCompilationException.class)
        .hasMessageContaining("query options");
  }

  @Test
  public void metricRoleRequiresMetricCompatibleType() {
    assertCreateRejected("CREATE TABLE t (s STRING METRIC) TABLE_TYPE = OFFLINE")
        .hasMessageContaining("metric-compatible");
  }

  @Test
  public void bytesMetricRoleIsAccepted() {
    CompiledCreateTable c = compileCreate("CREATE TABLE t (digest BYTES METRIC) TABLE_TYPE = OFFLINE");
    assertThat(c.getSchema().getFieldSpecFor("digest"))
        .isInstanceOf(MetricFieldSpec.class)
        .returns(DataType.BYTES, FieldSpec::getDataType);
  }

  @Test
  public void reservedTableTypePropertyRejected() {
    assertCreateRejected("CREATE TABLE t (id INT) TABLE_TYPE = OFFLINE PROPERTIES ('tableType' = 'OFFLINE')");
  }

  @Test
  public void streamPropertyOnOfflineTableRejected() {
    assertCreateRejected(
        "CREATE TABLE t (id INT) TABLE_TYPE = OFFLINE PROPERTIES ("
            + "  'stream.kafka.topic.name' = 'orders')");
  }

  @Test
  public void streamTypePropertyOnOfflineTableRejected() {
    assertCreateRejected("CREATE TABLE t (id INT) TABLE_TYPE = OFFLINE PROPERTIES ('streamType' = 'kafka')");
  }

  @Test
  public void invalidTaskPropertyShapeRejected() {
    assertCreateRejected("CREATE TABLE t (id INT) TABLE_TYPE = OFFLINE PROPERTIES ('task.foo' = 'bar')");
  }

  @Test
  public void replicationMustBeInteger() {
    assertCreateRejected("CREATE TABLE t (id INT) TABLE_TYPE = OFFLINE PROPERTIES ('replication' = 'abc')");
  }

  @Test
  public void realtimeWithoutTimeColumnEmitsWarning() {
    CompiledCreateTable c = compileCreate(
        "CREATE TABLE t (id INT) TABLE_TYPE = REALTIME");
    assertThat(c.getWarnings()).anyMatch(w -> w.contains("timeColumnName"), "mentions timeColumnName");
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
    assertThat(c.getSchema().getPrimaryKeyColumns()).containsExactly("id");
  }

  @Test
  public void compositePrimaryKeyPreservesOrder() {
    CompiledCreateTable c = compileCreate(
        "CREATE TABLE t (a INT, b STRING, c LONG) PRIMARY KEY (b, a) TABLE_TYPE = OFFLINE");
    assertThat(c.getSchema().getPrimaryKeyColumns()).containsExactly("b", "a");
  }

  @Test
  public void noPrimaryKeyClauseLeavesPrimaryKeyColumnsNull() {
    CompiledCreateTable c = compileCreate(
        "CREATE TABLE t (id INT) TABLE_TYPE = OFFLINE");
    assertThat(c.getSchema().getPrimaryKeyColumns()).isNull();
  }

  @Test
  public void primaryKeyReferencingUnknownColumnThrows() {
    assertCreateRejected("CREATE TABLE t (id INT) PRIMARY KEY (nonexistent) TABLE_TYPE = OFFLINE");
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
    assertThat(c.getWarnings()).anyMatch(w -> w.contains("DECIMAL"), "mentions DECIMAL");
  }

  @Test
  public void decimalWithoutPrecisionEmitsNoWarning() {
    CompiledCreateTable c = compileCreate("CREATE TABLE t (price DECIMAL) TABLE_TYPE = OFFLINE");
    assertThat(c.getWarnings()).noneMatch(w -> w.contains("DECIMAL"));
  }

  // -------------------------------------------------------------------------------------------
  // Helpers
  // -------------------------------------------------------------------------------------------

  private static AbstractThrowableAssert<?, ?> assertCreateRejected(String sql) {
    return assertThatThrownBy(() -> compileCreate(sql)).isInstanceOf(DdlCompilationException.class);
  }

  private static CompiledCreateTable compileCreate(String sql) {
    CompiledDdl c = DdlCompiler.compile(sql);
    assertThat(c.getOperation()).isEqualTo(DdlOperation.CREATE_TABLE);
    return (CompiledCreateTable) c;
  }
}
