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

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;


/// Tests the [CreateTableWithOptionsHandler] extension point: the default handler rejects the
/// options-defined `CREATE TABLE ... WITH (...)` form with actionable guidance, while a
/// registered handler receives the parsed name / flags / options and owns the compilation.
public class CreateTableWithOptionsHandlerTest {

  @AfterMethod
  public void restoreDefaultHandler() {
    /// The handler is process-wide; restore the default so sibling tests see rejecting behavior.
    DdlCompiler.setCreateTableWithOptionsHandler(new DefaultCreateTableWithOptionsHandler());
  }

  @Test
  public void defaultsToRejectingHandler() {
    assertThat(DdlCompiler.getCreateTableWithOptionsHandler()).isInstanceOf(DefaultCreateTableWithOptionsHandler.class);
  }

  @Test
  public void nullHandlerInstallationFailsFast() {
    // The getters are documented never-null; a null installation must fail at the setter rather
    // than as a confusing NPE on the next DDL compilation.
    assertThatThrownBy(() -> DdlCompiler.setCreateTableWithOptionsHandler(null))
        .isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> DdlCompiler.setMaterializedViewDdlHandler(null))
        .isInstanceOf(NullPointerException.class);
    // The previously installed handlers survive the rejected installation.
    assertThat(DdlCompiler.getCreateTableWithOptionsHandler()).isInstanceOf(DefaultCreateTableWithOptionsHandler.class);
  }

  @Test
  public void defaultHandlerRejectsWithGuidance() {
    assertThatThrownBy(
        () -> DdlCompiler.compile("CREATE TABLE trips WITH (type = 'iceberg')", DdlCompileContext.STATELESS))
        .isInstanceOf(DdlCompilationException.class)
        .hasMessageContainingAll("not supported", "column-list form");
  }

  @Test
  public void registeredHandlerReceivesParsedStatement() {
    RecordingHandler handler = new RecordingHandler();
    DdlCompiler.setCreateTableWithOptionsHandler(handler);

    CompiledDdl compiled = DdlCompiler.compile(
        "CREATE TABLE IF NOT EXISTS myDb.trips WITH ("
            + "  type = 'iceberg',"
            + "  catalog_type = 'rest',"
            + "  storage.region = 'us-west-2',"
            + "  enable_schema_evolution = true"
            + ")",
        DdlCompileContext.STATELESS);

    assertThat(handler._databaseName).isEqualTo("myDb");
    assertThat(handler._tableName).isEqualTo("trips");
    assertThat(handler._ifNotExists).isTrue();
    // Options arrive in declaration order with case-preserved keys and stringified values.
    assertThat(handler._options.keySet())
        .containsExactly("type", "catalog_type", "storage.region", "enable_schema_evolution");
    assertThat(handler._options)
        .containsEntry("type", "iceberg")
        .containsEntry("enable_schema_evolution", "true");

    assertThat(compiled).isSameAs(handler._result);
    assertThat(compiled.getOperation()).isEqualTo(DdlOperation.CREATE_TABLE);
  }

  @Test
  public void unqualifiedNameYieldsNullDatabase() {
    RecordingHandler handler = new RecordingHandler();
    DdlCompiler.setCreateTableWithOptionsHandler(handler);
    DdlCompiler.compile("CREATE TABLE trips WITH (type = 'iceberg')", DdlCompileContext.STATELESS);
    assertThat(handler._databaseName).isNull();
    assertThat(handler._tableName).isEqualTo("trips");
    assertThat(handler._ifNotExists).isFalse();
  }

  @Test
  public void emptyOptionsRejectedBeforeHandler() {
    RecordingHandler handler = new RecordingHandler();
    DdlCompiler.setCreateTableWithOptionsHandler(handler);
    assertThatThrownBy(() -> DdlCompiler.compile("CREATE TABLE trips WITH ()", DdlCompileContext.STATELESS))
        .isInstanceOf(DdlCompilationException.class)
        .hasMessageContaining("at least one option");
    assertThat(handler._tableName).as("Handler must not be invoked for empty options").isNull();
  }

  @Test
  public void duplicateOptionKeysRejectedBeforeHandler() {
    RecordingHandler handler = new RecordingHandler();
    DdlCompiler.setCreateTableWithOptionsHandler(handler);
    // Duplicate detection is case-insensitive, matching PROPERTIES behavior.
    assertThatThrownBy(() -> DdlCompiler.compile("CREATE TABLE trips WITH (type = 'iceberg', 'TYPE' = 'delta')",
        DdlCompileContext.STATELESS))
        .isInstanceOf(DdlCompilationException.class)
        .hasMessageContaining("Duplicate property key");
    assertThat(handler._tableName).as("Handler must not be invoked for duplicate options").isNull();
  }

  @Test
  public void handlerCannotRedirectStatementIdentity() {
    // The statement identity is fixed by the SQL text — authorization and persistence act on the
    // names carried by the returned object, so the compiler must reject a handler that returns a
    // different database/table/schema name or IF NOT EXISTS flag.
    DdlCompiler.setCreateTableWithOptionsHandler(
        (databaseName, tableName, ifNotExists, options, ctx) -> compiledFor(
            databaseName, "hijacked", "hijacked", ifNotExists));
    assertIdentityRejected("table name");

    DdlCompiler.setCreateTableWithOptionsHandler(
        (databaseName, tableName, ifNotExists, options, ctx) -> compiledFor(
            "otherDb", tableName, tableName, ifNotExists));
    assertIdentityRejected("database name");

    DdlCompiler.setCreateTableWithOptionsHandler(
        (databaseName, tableName, ifNotExists, options, ctx) -> compiledFor(
            databaseName, tableName, "otherSchema", ifNotExists));
    assertIdentityRejected("schema named");

    DdlCompiler.setCreateTableWithOptionsHandler(
        (databaseName, tableName, ifNotExists, options, ctx) -> compiledFor(
            databaseName, tableName, tableName, !ifNotExists));
    assertIdentityRejected("IF NOT EXISTS");

    DdlCompiler.setCreateTableWithOptionsHandler(
        (databaseName, tableName, ifNotExists, options, ctx) -> new CompiledCreateTable(
            databaseName, null, new TableConfigBuilder(TableType.OFFLINE).setTableName(tableName).build(),
            ifNotExists, new ArrayList<>()));
    assertIdentityRejected("schema");
  }

  private static CompiledCreateTable compiledFor(@Nullable String databaseName, String tableName,
      String schemaName, boolean ifNotExists) {
    Schema schema = new Schema();
    schema.setSchemaName(schemaName);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(tableName).build();
    return new CompiledCreateTable(databaseName, schema, tableConfig, ifNotExists, new ArrayList<>());
  }

  private static void assertIdentityRejected(String expectedFragment) {
    assertThatThrownBy(() -> DdlCompiler.compile("CREATE TABLE trips WITH (type = 'iceberg')",
        DdlCompileContext.STATELESS))
        .isInstanceOf(DdlCompilationException.class)
        .hasMessageContaining(expectedFragment);
  }

  @Test
  public void nullHandlerResultRejected() {
    DdlCompiler.setCreateTableWithOptionsHandler(
        (databaseName, tableName, ifNotExists, options, ctx) -> null);
    assertThatThrownBy(
        () -> DdlCompiler.compile("CREATE TABLE trips WITH (type = 'iceberg')", DdlCompileContext.STATELESS))
        .isInstanceOf(DdlCompilationException.class)
        .hasMessageContaining("returned no result");
  }

  @Test
  public void columnListFormBypassesHandler() {
    RecordingHandler handler = new RecordingHandler();
    DdlCompiler.setCreateTableWithOptionsHandler(handler);
    CompiledDdl compiled = DdlCompiler.compile(
        "CREATE TABLE events (id INT, name STRING) TABLE_TYPE = OFFLINE", DdlCompileContext.STATELESS);
    assertThat(compiled.getOperation()).isEqualTo(DdlOperation.CREATE_TABLE);
    assertThat(handler._tableName).as("Column-list form must not route through the options handler").isNull();
  }

  /// Records the arguments it was called with and returns a minimal valid compilation result.
  private static final class RecordingHandler implements CreateTableWithOptionsHandler {
    @Nullable
    private String _databaseName;
    @Nullable
    private String _tableName;
    private boolean _ifNotExists;
    private Map<String, String> _options = new LinkedHashMap<>();
    @Nullable
    private CompiledCreateTable _result;

    @Override
    public CompiledCreateTable compile(@Nullable String databaseName, String tableName, boolean ifNotExists,
        Map<String, String> options, DdlCompileContext ctx) {
      _databaseName = databaseName;
      _tableName = tableName;
      _ifNotExists = ifNotExists;
      _options = options;
      Schema schema = new Schema();
      schema.setSchemaName(tableName);
      TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(tableName).build();
      _result = new CompiledCreateTable(databaseName, schema, tableConfig, ifNotExists, new ArrayList<>());
      return _result;
    }
  }
}
