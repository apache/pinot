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
package org.apache.pinot.controller.api;

import java.util.List;
import org.apache.pinot.client.admin.PinotAdminClient;
import org.apache.pinot.client.admin.PinotAdminNotFoundException;
import org.apache.pinot.client.admin.PinotAdminValidationException;
import org.apache.pinot.common.evaluator.GroovyFunctionEvaluator;
import org.apache.pinot.controller.ControllerConf;
import org.apache.pinot.controller.helix.ControllerTest;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.config.table.UpsertConfig;
import org.apache.pinot.spi.config.table.ingestion.TransformConfig;
import org.apache.pinot.spi.data.ColumnNameMode;
import org.apache.pinot.spi.data.DimensionFieldSpec;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.LogicalTableConfig;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.apache.pinot.spi.utils.builder.TableNameBuilder;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


public class PinotSchemaRestletResourceTest {
  private static final ControllerTest TEST_INSTANCE = ControllerTest.getInstance();

  @BeforeClass
  public void setUp()
      throws Exception {
    TEST_INSTANCE.setupSharedStateAndValidate();
  }

  @Test
  public void testPostJson()
      throws Exception {
    String schemaString = "{\n" + "  \"schemaName\" : \"transcript\",\n" + "  \"dimensionFieldSpecs\" : [ {\n"
        + "    \"name\" : \"studentID\",\n" + "    \"dataType\" : \"STRING\"\n" + "  }, {\n"
        + "    \"name\" : \"firstName\",\n" + "    \"dataType\" : \"STRING\"\n" + "  }, {\n"
        + "    \"name\" : \"lastName\",\n" + "    \"dataType\" : \"STRING\"\n" + "  }, {\n"
        + "    \"name\" : \"gender\",\n" + "    \"dataType\" : \"STRING\"\n" + "  }, {\n"
        + "    \"name\" : \"subject\",\n" + "    \"dataType\" : \"STRING\"\n" + "  } ],\n"
        + "  \"metricFieldSpecs\" : [ {\n" + "    \"name\" : \"score\",\n" + "    \"dataType\" : \"FLOAT\"\n"
        + "  } ]}";
    final String response = TEST_INSTANCE.getOrCreateAdminClient().getSchemaClient().createSchema(schemaString);
    assertEquals(response, "{\"unrecognizedProperties\":{},\"status\":\"transcript successfully added\"}");
  }

  @Test
  public void testCreateUpdateSchema()
      throws Exception {
    PinotAdminClient adminClient = TEST_INSTANCE.getOrCreateAdminClient();
    String schemaName = "testSchema";
    Schema schema = TEST_INSTANCE.createDummySchema(schemaName);

    // Add the schema
    adminClient.getSchemaClient().createSchema(schema.toSingleLineJsonString());

    // Add a new column
    DimensionFieldSpec newColumnFieldSpec = new DimensionFieldSpec("newColumn", DataType.STRING, true);
    schema.addField(newColumnFieldSpec);

    // Update the schema with addSchema api and override off
    expectValidationException(
        () -> adminClient.getSchemaClient().createSchema(schema.toSingleLineJsonString(), false, false));

    // Update the schema with addSchema api and override on
    adminClient.getSchemaClient().createSchema(schema.toSingleLineJsonString());

    // Get the schema and verify the new column exists
    Schema remoteSchema = adminClient.getSchemaClient().getSchemaObject(schemaName);
    assertEquals(remoteSchema, schema);
    assertTrue(remoteSchema.hasColumn(newColumnFieldSpec.getName()));

    // Add another new column
    DimensionFieldSpec newColumnFieldSpec2 = new DimensionFieldSpec("newColumn2", DataType.STRING, true);
    schema.addField(newColumnFieldSpec2);

    // Update the schema with updateSchema api
    adminClient.getSchemaClient().updateSchema(schemaName, schema.toSingleLineJsonString());

    // Get the schema and verify both the new columns exist
    remoteSchema = adminClient.getSchemaClient().getSchemaObject(schemaName);
    assertEquals(remoteSchema, schema);
    assertTrue(remoteSchema.hasColumn(newColumnFieldSpec.getName()));
    assertTrue(remoteSchema.hasColumn(newColumnFieldSpec2.getName()));

    // Change the column data type - backward-incompatible change
    newColumnFieldSpec.setDataType(DataType.INT);

    // Update the schema with addSchema api and override on
    expectValidationException(() -> adminClient.getSchemaClient().createSchema(schema.toSingleLineJsonString()));

    // Update the schema with updateSchema api - verify the error message includes the actual reason
    expectValidationExceptionWithMessage(
        () -> adminClient.getSchemaClient().updateSchema(schemaName, schema.toSingleLineJsonString()),
        "Incompatible field specifications");

    // Change the column data type from STRING to BOOLEAN
    newColumnFieldSpec.setDataType(DataType.BOOLEAN);

    // Update the schema with addSchema api and override on, force on
    adminClient.getSchemaClient().createSchema(schema.toSingleLineJsonString(), true, true);

    // Change another column max length from default 512 to 2000
    newColumnFieldSpec2.setMaxLength(2000);
    // Change another column default null value from default "null" to "0"
    newColumnFieldSpec2.setDefaultNullValue("0");

    // Update the schema with addSchema api and override on
    adminClient.getSchemaClient().createSchema(schema.toSingleLineJsonString());

    // Get the schema and verify the default null value and max length have been changed
    remoteSchema = adminClient.getSchemaClient().getSchemaObject(schemaName);
    assertEquals(remoteSchema.getFieldSpecFor(newColumnFieldSpec2.getName()).getEffectiveMaxLength(), 2000);
    assertEquals(remoteSchema.getFieldSpecFor(newColumnFieldSpec2.getName()).getDefaultNullValue(), "0");

    // Change another column max length from 1000
    newColumnFieldSpec2.setMaxLength(1000);
    // Change another column default null value from default "null" to "1"
    newColumnFieldSpec2.setDefaultNullValue("1");

    // Update the schema with updateSchema api and override on
    adminClient.getSchemaClient().updateSchema(schemaName, schema.toSingleLineJsonString());

    // Get the schema and verify the default null value and max length have been changed
    remoteSchema = adminClient.getSchemaClient().getSchemaObject(schemaName);
    assertEquals(remoteSchema.getFieldSpecFor(newColumnFieldSpec2.getName()).getEffectiveMaxLength(), 1000);
    assertEquals(remoteSchema.getFieldSpecFor(newColumnFieldSpec2.getName()).getDefaultNullValue(), "1");

    // Add a new BOOLEAN column
    DimensionFieldSpec newColumnFieldSpec3 = new DimensionFieldSpec("newColumn3", DataType.BOOLEAN, true);
    schema.addField(newColumnFieldSpec3);

    // Update the schema with updateSchema api
    adminClient.getSchemaClient().updateSchema(schemaName, schema.toSingleLineJsonString());

    // Get the schema and verify the new column has BOOLEAN data type
    remoteSchema = adminClient.getSchemaClient().getSchemaObject(schemaName);
    assertEquals(remoteSchema.getFieldSpecFor(newColumnFieldSpec3.getName()).getDataType(), DataType.BOOLEAN);

    // Post invalid schema string
    String invalidSchemaString = schema.toSingleLineJsonString().substring(1);
    expectValidationException(() -> adminClient.getSchemaClient().createSchema(invalidSchemaString));
    expectValidationException(() -> adminClient.getSchemaClient().updateSchema(schemaName, invalidSchemaString));

    // Update schema with null schema name
    schema.setSchemaName(null);
    expectValidationException(
        () -> adminClient.getSchemaClient().updateSchema(schemaName, schema.toSingleLineJsonString()));

    // Update schema with non-matching schema name
    String newSchemaName = "newSchemaName";
    schema.setSchemaName(newSchemaName);
    expectValidationException(
        () -> adminClient.getSchemaClient().updateSchema(schemaName, schema.toSingleLineJsonString()));

    // Update non-existing schema
    expectNotFoundException(
        () -> adminClient.getSchemaClient().updateSchema(newSchemaName, schema.toSingleLineJsonString()));
  }

  /// An update that stops a query name from resolving to its column breaks queries like dropping a column does, so it
  /// needs `force`, while adding query names does not
  @Test
  public void testQueryNameChangesNeedForce()
      throws Exception {
    PinotAdminClient adminClient = TEST_INSTANCE.getOrCreateAdminClient();
    String schemaName = "queryNameChangesNeedForce";
    Schema schema = TEST_INSTANCE.createDummySchema(schemaName);
    schema.setColumnNameMode(ColumnNameMode.ALIASES_OVERRIDE);
    schema.getFieldSpecFor("dimA").setAliases(List.of("x"));
    adminClient.getSchemaClient().createSchema(schema.toSingleLineJsonString());
    try {
      // Adding an alias keeps every query name
      schema.getFieldSpecFor("dimA").setAliases(List.of("x", "y"));
      adminClient.getSchemaClient().updateSchema(schemaName, schema.toSingleLineJsonString());

      // Moving `x` to another column, and hiding `dimB` behind it
      schema.getFieldSpecFor("dimA").setAliases(List.of("y"));
      schema.getFieldSpecFor("dimB").setAliases(List.of("x"));
      expectValidationExceptionWithMessage(
          () -> adminClient.getSchemaClient().updateSchema(schemaName, schema.toSingleLineJsonString()),
          "Query names that no longer resolve to the same column (column name mode: ALIASES_OVERRIDE -> "
              + "ALIASES_OVERRIDE): [dimB, x]");
      // Back to the default mode, where aliases are not query names
      Schema nameMode = Schema.fromString(adminClient.getSchemaClient().getSchemaObject(schemaName)
          .toSingleLineJsonString());
      nameMode.setColumnNameMode(ColumnNameMode.NAME);
      expectValidationExceptionWithMessage(
          () -> adminClient.getSchemaClient().updateSchema(schemaName, nameMode.toSingleLineJsonString()), "[x, y]");

      adminClient.getSchemaClient().createSchema(schema.toSingleLineJsonString(), true, true);
      assertEquals(adminClient.getSchemaClient().getSchemaObject(schemaName).getFieldSpecFor("dimB").getAliases(),
          List.of("x"));
    } finally {
      adminClient.getSchemaClient().deleteSchema(schemaName);
    }
  }

  // Exercise legacy FieldSpec transforms still accepted in persisted schemas.
  @SuppressWarnings("deprecation")
  @Test
  public void testSchemaGroovyPolicy()
      throws Exception {
    PinotAdminClient adminClient = TEST_INSTANCE.getOrCreateAdminClient();
    ControllerConf controllerConf = TEST_INSTANCE.getControllerConfig();
    boolean originalDisableGroovy = controllerConf.isDisableIngestionGroovy();
    String schemaName = "schemaGroovyPolicy";
    Schema schema = new Schema.SchemaBuilder().setSchemaName(schemaName)
        .addSingleValueDimension("source", DataType.STRING)
        .addSingleValueDimension("groovySource", DataType.STRING)
        .addSingleValueDimension("result", DataType.STRING).build();
    String disabledMessage = "Groovy transform functions are disabled for schema";
    try {
      TEST_INSTANCE.setClusterIngestionGroovyConfig(null);
      // Even invalid Groovy must be rejected by policy before evaluator compilation.
      for (String prefix : List.of("Groovy", "groovy", "gRoOvY")) {
        schema.getFieldSpecFor("result").setTransformFunction(prefix + "({ def invalid = }, source)");
        expectValidationExceptionWithMessage(
            () -> adminClient.getSchemaClient().validateSchema(schema.toSingleLineJsonString()), disabledMessage);
      }
      schema.getFieldSpecFor("result").setTransformFunction("Groovy({source.reverse()}, source)");
      expectValidationExceptionWithMessage(
          () -> adminClient.getSchemaClient().createSchema(schema.toSingleLineJsonString()), disabledMessage);

      schema.getFieldSpecFor("result").setTransformFunction("groovySource");
      adminClient.getSchemaClient().validateSchema(schema.toSingleLineJsonString());
      schema.getFieldSpecFor("result").setTransformFunction("reverse(source)");
      adminClient.getSchemaClient().createSchema(schema.toSingleLineJsonString());
      schema.getFieldSpecFor("result").setTransformFunction("Groovy({source.reverse()}, source)");
      expectValidationExceptionWithMessage(
          () -> adminClient.getSchemaClient().updateSchema(schemaName, schema.toSingleLineJsonString()),
          disabledMessage);

      TEST_INSTANCE.setClusterIngestionGroovyConfig("false");
      adminClient.getSchemaClient().validateSchema(schema.toSingleLineJsonString());
      adminClient.getSchemaClient().updateSchema(schemaName, schema.toSingleLineJsonString());
      adminClient.getSchemaClient().deleteSchema(schemaName);
      adminClient.getSchemaClient().createSchema(schema.toSingleLineJsonString());
    } finally {
      TEST_INSTANCE.setClusterIngestionGroovyConfig(Boolean.toString(originalDisableGroovy));
      TEST_INSTANCE.getHelixResourceManager().deleteSchema(schemaName);
    }
  }

  /// The stored table config is resolved when it is read, so the schema update must not resolve it again.
  @Test
  public void testUpdateSchemaOfTableWithEscapedTemplate()
      throws Exception {
    PinotAdminClient adminClient = TEST_INSTANCE.getOrCreateAdminClient();
    boolean originalDisableGroovy = TEST_INSTANCE.getControllerConfig().isDisableIngestionGroovy();
    String tableName = "escapedTemplateTable";
    Schema schema = TEST_INSTANCE.createDummySchema(tableName);
    UpsertConfig upsertConfig = new UpsertConfig(UpsertConfig.Mode.NONE);
    upsertConfig.setPostPartialUpsertTransformConfigs(
        List.of(new TransformConfig("dimA", "$${unset.test.variable}")));
    TableConfig tableConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName(tableName).setUpsertConfig(upsertConfig).build();
    try {
      TEST_INSTANCE.setClusterIngestionGroovyConfig(null);
      adminClient.getSchemaClient().createSchema(schema.toSingleLineJsonString());
      adminClient.getTableClient().createTable(tableConfig.toJsonString(), null);
      schema.addField(new DimensionFieldSpec("newColumn", DataType.STRING, true));
      adminClient.getSchemaClient().updateSchema(tableName, schema.toSingleLineJsonString());
      assertTrue(adminClient.getSchemaClient().getSchemaObject(tableName).hasColumn("newColumn"));
    } finally {
      TEST_INSTANCE.setClusterIngestionGroovyConfig(Boolean.toString(originalDisableGroovy));
      TEST_INSTANCE.getHelixResourceManager().deleteOfflineTable(tableName);
      TEST_INSTANCE.getHelixResourceManager().deleteSchema(tableName);
    }
  }

  // Empty legacy transforms on virtual map fields must not compile implicit Groovy during REST validation.
  @SuppressWarnings("deprecation")
  @Test
  public void testImplicitMapTransformsWithGroovyDisabled()
      throws Exception {
    boolean originalDisableGroovy = TEST_INSTANCE.getControllerConfig().isDisableIngestionGroovy();
    try {
      TEST_INSTANCE.setClusterIngestionGroovyConfig(null);
      GroovyFunctionEvaluator.setIngestionGroovyDisabled(true);
      for (String suffix : List.of("__KEYS", "__VALUES")) {
        Schema schema = new Schema.SchemaBuilder().setSchemaName("implicitMapTransform")
            .addSingleValueDimension("attrs" + suffix, DataType.STRING).build();
        DimensionFieldSpec fieldSpec = schema.getDimensionFieldSpecs().get(0);
        fieldSpec.setTransformFunction("");
        fieldSpec.setVirtualColumnProvider("test");
        TEST_INSTANCE.getOrCreateAdminClient().getSchemaClient().validateSchema(schema.toSingleLineJsonString());
      }
    } finally {
      GroovyFunctionEvaluator.setIngestionGroovyDisabled(false);
      TEST_INSTANCE.setClusterIngestionGroovyConfig(Boolean.toString(originalDisableGroovy));
    }
  }

  @Test
  public void testUnrecognizedProperties()
      throws Exception {
    PinotAdminClient adminClient = TEST_INSTANCE.getOrCreateAdminClient();
    String schemaStringWithExtraProps =
        "{\n" + "  \"schemaName\" : \"transcript2\",\"illegalKey1\" : 1, \n" + "  \"dimensionFieldSpecs\" : [ {\n"
            + "    \"name\" : \"studentID\",\n" + "    \"dataType\" : \"STRING\"\n" + "  }, {\n"
            + "    \"name\" : \"firstName\",\n" + "    \"dataType\" : \"STRING\"\n" + "  }, {\n"
            + "    \"name\" : \"lastName\",\n" + "    \"dataType\" : \"STRING\"\n" + "  }, {\n"
            + "    \"name\" : \"gender\",\n" + "    \"dataType\" : \"STRING\"\n" + "  }, {\n"
            + "    \"name\" : \"subject\",\n" + "    \"dataType\" : \"STRING\"\n" + "  } ],\n"
            + "  \"metricFieldSpecs\" : [ {\n" + "    \"name\" : \"score\",\n" + "    \"dataType\" : \"FLOAT\"\n"
            + "  } ]}";

    String response = adminClient.getSchemaClient().validateSchema(schemaStringWithExtraProps);
    assertTrue(response.contains("\"/illegalKey1\":1"));

    response = adminClient.getSchemaClient().createSchema(schemaStringWithExtraProps);
    assertEquals(response,
        "{\"unrecognizedProperties\":{\"/illegalKey1\":1},\"status\":\"transcript2 successfully added\"}");

    response = adminClient.getSchemaClient().updateSchema("transcript2", schemaStringWithExtraProps);
    assertEquals(response,
        "{\"unrecognizedProperties\":{\"/illegalKey1\":1},\"status\":\"transcript2 successfully added\"}");
  }

  @Test
  public void testUnrecognizedPropertiesFileEndpoints()
      throws Exception {
    PinotAdminClient adminClient = TEST_INSTANCE.getOrCreateAdminClient();
    String schemaStringWithExtraProps =
        "{\n" + "  \"schemaName\" : \"transcript2\",\"illegalKey1\" : 1, \n" + "  \"dimensionFieldSpecs\" : [ {\n"
            + "    \"name\" : \"studentID\",\n" + "    \"dataType\" : \"STRING\"\n" + "  }, {\n"
            + "    \"name\" : \"firstName\",\n" + "    \"dataType\" : \"STRING\"\n" + "  }, {\n"
            + "    \"name\" : \"lastName\",\n" + "    \"dataType\" : \"STRING\"\n" + "  }, {\n"
            + "    \"name\" : \"gender\",\n" + "    \"dataType\" : \"STRING\"\n" + "  }, {\n"
            + "    \"name\" : \"subject\",\n" + "    \"dataType\" : \"STRING\"\n" + "  } ],\n"
            + "  \"metricFieldSpecs\" : [ {\n" + "    \"name\" : \"score\",\n" + "    \"dataType\" : \"FLOAT\"\n"
            + "  } ]}";

    String response = adminClient.getSchemaClient().validateSchema(schemaStringWithExtraProps);
    assertTrue(response.contains("\"/illegalKey1\":1"));

    response = adminClient.getSchemaClient().createSchema(schemaStringWithExtraProps);
    assertEquals(response,
        "{\"unrecognizedProperties\":{\"/illegalKey1\":1},\"status\":\"transcript2 successfully added\"}");

    response = adminClient.getSchemaClient().updateSchema("transcript2", schemaStringWithExtraProps);
    assertEquals(response,
        "{\"unrecognizedProperties\":{\"/illegalKey1\":1},\"status\":\"transcript2 successfully added\"}");
  }

  @Test
  public void testRejectDeprecatedTimeFieldSpec()
      throws Exception {
    PinotAdminClient adminClient = TEST_INSTANCE.getOrCreateAdminClient();
    String timeSchemaJson = "{\n"
        + "  \"schemaName\" : \"legacyTimeSchema\",\n"
        + "  \"dimensionFieldSpecs\" : [ { \"name\" : \"d1\", \"dataType\" : \"STRING\" } ],\n"
        + "  \"timeFieldSpec\" : {\n"
        + "    \"incomingGranularitySpec\" : { \"name\" : \"ts\", \"dataType\" : \"LONG\","
        + " \"timeType\" : \"MILLISECONDS\" }\n"
        + "  }\n"
        + "}";

    // POST must reject because TimeFieldSpec is deprecated; the check lives in SchemaUtils.validate so the
    // POST/PUT/validate paths are uniformly strict. Existing schemas already in ZK keep loading because the
    // single-arg SchemaUtils.validate(schema) used by server-side load does NOT apply this check.
    RuntimeException runtimeException = expectThrows(RuntimeException.class,
        () -> runUnchecked(() -> adminClient.getSchemaClient().createSchema(timeSchemaJson)));
    Throwable cause = unwrap(runtimeException);
    assertTrue(cause instanceof PinotAdminValidationException, "Unexpected exception: " + cause);
    assertTrue(cause.getMessage().contains("TimeFieldSpec"),
        "Expected TimeFieldSpec error, got: " + cause.getMessage());

    // The /schemas/validate endpoint follows the same rule (also routes through SchemaUtils.validate).
    RuntimeException validateException = expectThrows(RuntimeException.class,
        () -> runUnchecked(() -> adminClient.getSchemaClient().validateSchema(timeSchemaJson)));
    Throwable validateCause = unwrap(validateException);
    assertTrue(validateCause instanceof PinotAdminValidationException, "Unexpected exception: " + validateCause);
    assertTrue(validateCause.getMessage().contains("TimeFieldSpec"),
        "Expected TimeFieldSpec error, got: " + validateCause.getMessage());
  }

  @Test
  public void testNonDeterministicSchemaTransformCreateAndLegacyUpdate()
      throws Exception {
    PinotAdminClient adminClient = TEST_INSTANCE.getOrCreateAdminClient();
    String schemaName = "legacyNonDeterministicSchemaTransform";
    Schema schema = TEST_INSTANCE.createDummySchema(schemaName);
    DimensionFieldSpec eventTimeField = new DimensionFieldSpec("eventTimeMs", DataType.LONG, true);
    eventTimeField.setTransformFunction("now()");
    schema.addField(eventTimeField);
    try {
      expectValidationExceptionWithMessage(
          () -> adminClient.getSchemaClient().createSchema(schema.toSingleLineJsonString()),
          "Function 'now' has VOLATILE volatility");
      expectValidationExceptionWithMessage(
          () -> adminClient.getSchemaClient().validateSchema(schema.toSingleLineJsonString()),
          "Function 'now' has VOLATILE volatility");

      // Seed below the REST validation layer to model a schema persisted before this validation existed.
      TEST_INSTANCE.getHelixResourceManager().addSchema(schema, false, false);

      Schema update = adminClient.getSchemaClient().getSchemaObject(schemaName);
      update.addField(new DimensionFieldSpec("newColumn", DataType.STRING, true));
      adminClient.getSchemaClient().validateSchema(update.toSingleLineJsonString());
      adminClient.getSchemaClient().updateSchema(schemaName, update.toSingleLineJsonString());

      Schema stored = adminClient.getSchemaClient().getSchemaObject(schemaName);
      assertTrue(stored.hasColumn("newColumn"));
      assertEquals(stored.getFieldSpecFor("eventTimeMs").getTransformFunction(), "now()");

      update.getFieldSpecFor("eventTimeMs").setTransformFunction("plus(now(), 1)");
      expectValidationExceptionWithMessage(
          () -> adminClient.getSchemaClient().validateSchema(update.toSingleLineJsonString()),
          "Function 'now' has VOLATILE volatility");
      expectValidationExceptionWithMessage(
          () -> adminClient.getSchemaClient().updateSchema(schemaName, update.toSingleLineJsonString()),
          "Function 'now' has VOLATILE volatility");
    } finally {
      TEST_INSTANCE.getHelixResourceManager().deleteSchema(schemaName);
    }
  }

  @Test
  public void testSchemaDeletionWithLogicalTable()
      throws Exception {
    String logicalTableName = "logical_table";
    String physicalTable = "physical_table";
    PinotAdminClient adminClient = TEST_INSTANCE.getOrCreateAdminClient();
    TEST_INSTANCE.addDummySchema(physicalTable);
    TEST_INSTANCE.addTableConfig(ControllerTest.createDummyTableConfig(physicalTable, TableType.OFFLINE));
    TEST_INSTANCE.addDummySchema(logicalTableName);

    // Create a logical table
    LogicalTableConfig logicalTableConfig =
        ControllerTest.getDummyLogicalTableConfig(logicalTableName,
            List.of(TableNameBuilder.OFFLINE.tableNameWithType(physicalTable)), "DefaultTenant");
    String response =
        adminClient.getLogicalTableClient().createLogicalTable(logicalTableConfig.toSingleLineJsonString());
    assertEquals(response,
        "{\"unrecognizedProperties\":{},\"status\":\"logical_table logical table successfully added.\"}");

    // Delete schema should fail because logical table exists
    Exception deleteException =
        expectThrows(Exception.class, () -> adminClient.getSchemaClient().deleteSchema(logicalTableName));
    Throwable deleteCause = unwrap(deleteException);
    assertTrue(deleteCause instanceof PinotAdminValidationException);
    assertTrue(deleteCause.getMessage().contains("Cannot delete schema logical_table, as it is "
        + "associated with logical table"), deleteCause.getMessage());

    // Delete logical table
    response = adminClient.getLogicalTableClient().deleteLogicalTable(logicalTableName);
    assertEquals(response, "{\"status\":\"logical_table logical table successfully deleted.\"}");

    // Delete schema should succeed now
    response = adminClient.getSchemaClient().deleteSchema(logicalTableName);
    assertEquals(response, "{\"status\":\"Schema logical_table deleted\"}");
  }

  @FunctionalInterface
  private interface ThrowingRunnable {
    void run()
        throws Exception;
  }

  private void expectValidationException(ThrowingRunnable runnable) {
    RuntimeException runtimeException =
        expectThrows(RuntimeException.class, () -> runUnchecked(runnable));
    Throwable cause = unwrap(runtimeException);
    assertTrue(cause instanceof PinotAdminValidationException, "Unexpected exception: " + cause);
  }

  private void expectValidationExceptionWithMessage(ThrowingRunnable runnable, String expectedMessageSubstring) {
    RuntimeException runtimeException =
        expectThrows(RuntimeException.class, () -> runUnchecked(runnable));
    Throwable cause = unwrap(runtimeException);
    assertTrue(cause instanceof PinotAdminValidationException, "Unexpected exception: " + cause);
    assertTrue(cause.getMessage().contains(expectedMessageSubstring),
        "Expected message to contain '" + expectedMessageSubstring + "' but was: " + cause.getMessage());
  }

  private void expectNotFoundException(ThrowingRunnable runnable) {
    RuntimeException runtimeException =
        expectThrows(RuntimeException.class, () -> runUnchecked(runnable));
    Throwable cause = unwrap(runtimeException);
    assertTrue(cause instanceof PinotAdminNotFoundException, "Unexpected exception: " + cause);
  }

  private void runUnchecked(ThrowingRunnable runnable) {
    try {
      runnable.run();
    } catch (RuntimeException e) {
      throw e;
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  private Throwable unwrap(Throwable throwable) {
    Throwable current = throwable;
    while (current.getCause() != null && current.getCause() != current) {
      current = current.getCause();
    }
    return current;
  }

  @AfterClass
  public void tearDown() {
    TEST_INSTANCE.cleanup();
  }
}
