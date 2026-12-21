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
package org.apache.pinot.spi.data;

import java.util.List;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


/// Tests the schema-level [ColumnNameMode]: JSON round trips, tolerance of unknown values and per-mode validation of
/// query names.
public class SchemaColumnNameModeTest {
  private static final String SCHEMA_JSON_WITHOUT_MODE = "{\"schemaName\":\"t\",\"dimensionFieldSpecs\":"
      + "[{\"name\":\"a\",\"dataType\":\"INT\",\"aliases\":[\"x\"]}]}";

  @Test
  public void testDefaultModeIsOmittedFromJson()
      throws Exception {
    Schema schema = Schema.fromString(SCHEMA_JSON_WITHOUT_MODE);
    assertEquals(schema.getColumnNameMode(), ColumnNameMode.NAME);
    assertFalse(schema.toJsonObject().has("columnNameMode"));

    // Setting the default explicitly does not change the JSON or equality
    Schema explicitDefault = Schema.fromString(SCHEMA_JSON_WITHOUT_MODE);
    explicitDefault.setColumnNameMode(ColumnNameMode.NAME);
    assertFalse(explicitDefault.toJsonObject().has("columnNameMode"));
    assertEquals(explicitDefault, schema);
    Schema explicitDefaultInJson = Schema.fromString(withMode("NAME"));
    assertFalse(explicitDefaultInJson.toJsonObject().has("columnNameMode"));
    assertEquals(explicitDefaultInJson, schema);
  }

  @Test
  public void testKnownModeRoundTrip()
      throws Exception {
    for (ColumnNameMode mode : List.of(ColumnNameMode.NAME_AND_ALIASES, ColumnNameMode.ALIASES_OVERRIDE)) {
      Schema schema = Schema.fromString(withMode(mode.name()));
      assertEquals(schema.getColumnNameMode(), mode);
      assertEquals(schema.toJsonObject().get("columnNameMode").asText(), mode.name());
      Schema roundTripped = Schema.fromString(schema.toSingleLineJsonString());
      assertEquals(roundTripped.getColumnNameMode(), mode);
      assertEquals(roundTripped, schema);
      assertEquals(roundTripped.hashCode(), schema.hashCode());
      assertNotEquals(schema, Schema.fromString(SCHEMA_JSON_WITHOUT_MODE));
    }

    // Known values are matched ignoring case and stored by their canonical name
    Schema lowerCase = Schema.fromString(withMode("aliases_override"));
    assertEquals(lowerCase.getColumnNameMode(), ColumnNameMode.ALIASES_OVERRIDE);
    assertEquals(lowerCase.toJsonObject().get("columnNameMode").asText(), "ALIASES_OVERRIDE");
  }

  @Test
  public void testUnknownModeIsReadAsDefaultAndPreserved()
      throws Exception {
    Schema schema = Schema.fromString(withMode("SOME_FUTURE_MODE"));
    assertEquals(schema.getColumnNameMode(), ColumnNameMode.NAME);
    // Written back unchanged, so a read-modify-write by this version does not drop it
    assertEquals(schema.toJsonObject().get("columnNameMode").asText(), "SOME_FUTURE_MODE");
    assertEquals(Schema.fromString(schema.toSingleLineJsonString()), schema);
    assertNotEquals(schema, Schema.fromString(SCHEMA_JSON_WITHOUT_MODE));
    // Not validated as an alias mode
    schema.validate();
    schema.validateQueryNames(true);
    // Reported, so the controller can reject it on submit
    assertEquals(schema.getUnrecognizedColumnNameMode(), "SOME_FUTURE_MODE");
    assertNull(Schema.fromString(withMode("aliases_override")).getUnrecognizedColumnNameMode());
    assertNull(Schema.fromString(SCHEMA_JSON_WITHOUT_MODE).getUnrecognizedColumnNameMode());
  }

  @Test
  public void testModeIsKeptByCopies()
      throws Exception {
    Schema schema = Schema.fromString(withMode("ALIASES_OVERRIDE"));
    assertEquals(schema.withoutVirtualColumns().getColumnNameMode(), ColumnNameMode.ALIASES_OVERRIDE);
    assertEquals(Schema.cloneSchemaWithName(schema, "u").getColumnNameMode(), ColumnNameMode.ALIASES_OVERRIDE);
    Schema unknown = Schema.fromString(withMode("SOME_FUTURE_MODE"));
    assertEquals(unknown.withoutVirtualColumns().toJsonObject().get("columnNameMode").asText(), "SOME_FUTURE_MODE");
  }

  @Test
  public void testBuilderSetsMode() {
    Schema schema = new Schema.SchemaBuilder().setSchemaName("t").setColumnNameMode(ColumnNameMode.ALIASES_OVERRIDE)
        .addSingleValueDimension("a", DataType.INT).build();
    assertEquals(schema.getColumnNameMode(), ColumnNameMode.ALIASES_OVERRIDE);
  }

  @Test
  public void testNameModeIgnoresAliases() {
    // Aliases that would be invalid in an alias mode are not checked in NAME mode
    Schema schema = schema(ColumnNameMode.NAME, column("a", "b"), column("b", "$docId"), column("c", "B"));
    schema.validate();
    schema.validateQueryNames(true);
    schema.validateQueryNames(false);
  }

  @DataProvider
  public Object[][] aliasModes() {
    return new Object[][]{{ColumnNameMode.NAME_AND_ALIASES}, {ColumnNameMode.ALIASES_OVERRIDE}};
  }

  @Test(dataProvider = "aliasModes")
  public void testValidAliases(ColumnNameMode mode) {
    // Several aliases per column; aliases may hold characters Pinot names cannot, such as a space; an alias equal to
    // the column's own name, ignoring case, still refers to one column; `$` aliases that are not virtual columns are
    // allowed
    Schema schema =
        schema(mode, column("a", "x", "a.b"), column("b", "B", "my col"), column("c"), column("d", "$dropped_7"));
    schema.validateQueryNames(true);
    schema.validateQueryNames(false);
  }

  @Test(dataProvider = "aliasModes")
  public void testAliasesMustBeUnique(ColumnNameMode mode) {
    assertInvalid(schema(mode, column("a", "x"), column("b", "x")), "collides");
    // Names that differ only in case collide only when the cluster ignores case
    Schema schema = schema(mode, column("a", "x"), column("b", "X"));
    assertInvalid(schema, true, "collides");
    schema.validateQueryNames(false);
  }

  @Test(dataProvider = "aliasModes")
  public void testAliasMustNotCollideWithUnaliasedColumn(ColumnNameMode mode) {
    // `b` has no alias, so it is queried by its name
    assertInvalid(schema(mode, column("a", "b"), column("b")), "collides");
    Schema schema = schema(mode, column("a", "B"), column("b"));
    assertInvalid(schema, true, "collides");
    schema.validateQueryNames(false);
  }

  @Test(dataProvider = "aliasModes")
  public void testUnaliasedNamesMustBeUniqueIgnoringCaseOnlyWhenIgnoringCase(ColumnNameMode mode) {
    // As for column names in the default mode, see SchemaUtils.validate(Schema, boolean)
    Schema schema = schema(mode, column("a"), column("A"));
    assertInvalid(schema, true, "collides");
    schema.validateQueryNames(false);
  }

  @Test(dataProvider = "aliasModes")
  public void testAliasMustNotCollideWithVirtualColumn(ColumnNameMode mode) {
    // Ignoring case even on a case-sensitive cluster
    assertInvalid(schema(mode, column("a", "$docId")), "virtual column");
    assertInvalid(schema(mode, column("a", "$DOCID")), "virtual column");
    assertInvalid(schema(mode, column("a", "$segmentName")), "virtual column");
  }

  @Test(dataProvider = "aliasModes")
  public void testBlankAliasIsRejected(ColumnNameMode mode) {
    assertInvalid(schema(mode, column("a", " ")), "blank alias");
  }

  @Test
  public void testNameAndAliasesRejectsNameEqualToAnotherColumnsAlias() {
    // A swap: `a` is aliased `b` and `b` is aliased `a`. Both names stay queryable in NAME_AND_ALIASES, so each name
    // would refer to two columns.
    assertInvalid(schema(ColumnNameMode.NAME_AND_ALIASES, column("a", "b"), column("b", "a")), "collides");
    assertInvalid(schema(ColumnNameMode.NAME_AND_ALIASES, column("a", "x"), column("x", "y")), "collides");
    Schema schema = schema(ColumnNameMode.NAME_AND_ALIASES, column("a"), column("A", "y"));
    assertInvalid(schema, true, "collides");
    schema.validateQueryNames(false);
  }

  @Test
  public void testAliasesOverrideAllowsNameEqualToAnotherColumnsAlias() {
    // In ALIASES_OVERRIDE the name of an aliased column is no longer queryable, so a swap or a rename followed by an
    // add is valid
    schema(ColumnNameMode.ALIASES_OVERRIDE, column("a", "b"), column("b", "a")).validateQueryNames(true);
    schema(ColumnNameMode.ALIASES_OVERRIDE, column("a", "x"), column("x", "y")).validateQueryNames(true);
    schema(ColumnNameMode.ALIASES_OVERRIDE, column("a", "x"), column("x", "y"), column("c")).validateQueryNames(true);
  }

  @Test
  public void testAliasesOverrideVirtualColumnsKeepTheirName() {
    // Virtual columns have no aliases and stay queryable, so an alias still cannot take their name
    Schema schema = schema(ColumnNameMode.ALIASES_OVERRIDE, column("a", "x"));
    BuiltInVirtualColumnDefinitions.addToSchema(schema);
    schema.validateQueryNames(true);
    schema.validateQueryNames(false);
    assertInvalid(schema(ColumnNameMode.ALIASES_OVERRIDE, column("a", "$hostName")), "virtual column");
  }

  /// Servers call [Schema#validate()] whenever they start consuming a segment, so it does not check aliases: a stored
  /// schema must never stop ingestion over names that only queries use. Building a schema does not check them either.
  @Test
  public void testValidateAndBuildDoNotCheckAliases() {
    DimensionFieldSpec fieldSpec = new DimensionFieldSpec("a", DataType.INT, true);
    fieldSpec.setAliases(List.of("$docId"));
    Schema schema = new Schema.SchemaBuilder().setSchemaName("t").setColumnNameMode(ColumnNameMode.ALIASES_OVERRIDE)
        .addField(fieldSpec).build();
    schema.validate();
    assertInvalid(schema, "virtual column");
  }

  @Test
  public void testFromString() {
    assertEquals(ColumnNameMode.fromString("NAME_AND_ALIASES"), ColumnNameMode.NAME_AND_ALIASES);
    assertEquals(ColumnNameMode.fromString(" aliases_override "), ColumnNameMode.ALIASES_OVERRIDE);
    assertNull(ColumnNameMode.fromString("ALIASES"));
    assertNull(ColumnNameMode.fromString("ALIASES_ONLY"));
    assertNull(ColumnNameMode.fromString(null));
  }

  private static String withMode(String mode) {
    return SCHEMA_JSON_WITHOUT_MODE.replace("{\"schemaName\":\"t\",", "{\"schemaName\":\"t\",\"columnNameMode\":\""
        + mode + "\",");
  }

  private static DimensionFieldSpec column(String name, String... aliases) {
    DimensionFieldSpec fieldSpec = new DimensionFieldSpec(name, DataType.STRING, true);
    fieldSpec.setAliases(List.of(aliases));
    return fieldSpec;
  }

  /// Builds a schema without validating it, so each test validates explicitly.
  private static Schema schema(ColumnNameMode mode, FieldSpec... fieldSpecs) {
    Schema schema = new Schema();
    schema.setSchemaName("t");
    schema.setColumnNameMode(mode);
    for (FieldSpec fieldSpec : fieldSpecs) {
      schema.addField(fieldSpec);
    }
    return schema;
  }

  /// Asserts the query names are invalid whether or not the cluster ignores case
  private static void assertInvalid(Schema schema, String expectedMessagePart) {
    assertInvalid(schema, true, expectedMessagePart);
    assertInvalid(schema, false, expectedMessagePart);
  }

  private static void assertInvalid(Schema schema, boolean ignoreCase, String expectedMessagePart) {
    IllegalStateException e =
        expectThrows(IllegalStateException.class, () -> schema.validateQueryNames(ignoreCase));
    assertTrue(e.getMessage().contains(expectedMessagePart), e.getMessage());
  }
}
