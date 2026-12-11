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
    for (ColumnNameMode mode : List.of(ColumnNameMode.NAME_AND_ALIASES, ColumnNameMode.ALIASES_ONLY)) {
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
    Schema lowerCase = Schema.fromString(withMode("aliases_only"));
    assertEquals(lowerCase.getColumnNameMode(), ColumnNameMode.ALIASES_ONLY);
    assertEquals(lowerCase.toJsonObject().get("columnNameMode").asText(), "ALIASES_ONLY");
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
    // Reported, so the controller can reject it on submit
    assertEquals(schema.getUnrecognizedColumnNameMode(), "SOME_FUTURE_MODE");
    assertNull(Schema.fromString(withMode("aliases_only")).getUnrecognizedColumnNameMode());
    assertNull(Schema.fromString(SCHEMA_JSON_WITHOUT_MODE).getUnrecognizedColumnNameMode());
  }

  @Test
  public void testModeIsKeptByCopies()
      throws Exception {
    Schema schema = Schema.fromString(withMode("ALIASES_ONLY"));
    assertEquals(schema.withoutVirtualColumns().getColumnNameMode(), ColumnNameMode.ALIASES_ONLY);
    assertEquals(Schema.cloneSchemaWithName(schema, "u").getColumnNameMode(), ColumnNameMode.ALIASES_ONLY);
    Schema unknown = Schema.fromString(withMode("SOME_FUTURE_MODE"));
    assertEquals(unknown.withoutVirtualColumns().toJsonObject().get("columnNameMode").asText(), "SOME_FUTURE_MODE");
  }

  @Test
  public void testBuilderSetsMode() {
    Schema schema = new Schema.SchemaBuilder().setSchemaName("t").setColumnNameMode(ColumnNameMode.ALIASES_ONLY)
        .addSingleValueDimension("a", DataType.INT).build();
    assertEquals(schema.getColumnNameMode(), ColumnNameMode.ALIASES_ONLY);
  }

  @Test
  public void testNameModeIgnoresAliases() {
    // Aliases that would be invalid in an alias mode are not checked in NAME mode
    Schema schema = schema(ColumnNameMode.NAME, column("a", "b"), column("b", "$docId"), column("c", "B"));
    schema.validate();
  }

  @DataProvider
  public Object[][] aliasModes() {
    return new Object[][]{{ColumnNameMode.NAME_AND_ALIASES}, {ColumnNameMode.ALIASES_ONLY}};
  }

  @Test(dataProvider = "aliasModes")
  public void testValidAliases(ColumnNameMode mode) {
    // Several aliases per column; aliases may hold characters Pinot names cannot; an alias equal to the column's own
    // name, ignoring case, still refers to one column; `$` aliases that are not virtual columns are allowed
    schema(mode, column("a", "x", "a.b"), column("b", "B", "my col"), column("c"), column("d", "$dropped_7"))
        .validate();
  }

  @Test(dataProvider = "aliasModes")
  public void testAliasesMustBeUniqueIgnoringCase(ColumnNameMode mode) {
    assertInvalid(schema(mode, column("a", "x"), column("b", "x")), "collides");
    assertInvalid(schema(mode, column("a", "x"), column("b", "X")), "collides");
  }

  @Test
  public void testNameAndAliasesAliasMustNotCollideWithUnaliasedColumn() {
    // `b` has no alias, so it is queried by its name
    assertInvalid(schema(ColumnNameMode.NAME_AND_ALIASES, column("a", "b"), column("b")), "collides");
    assertInvalid(schema(ColumnNameMode.NAME_AND_ALIASES, column("a", "B"), column("b")), "collides");
  }

  @Test(dataProvider = "aliasModes")
  public void testAliasMustNotCollideWithVirtualColumn(ColumnNameMode mode) {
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
    assertInvalid(schema(ColumnNameMode.NAME_AND_ALIASES, column("a"), column("A", "y")), "collides");
  }

  @Test
  public void testAliasesOnlyAllowsNameEqualToAnotherColumnsAlias() {
    // In ALIASES_ONLY the name of an aliased column is storage-only, so a swap or a rename followed by an add is valid
    schema(ColumnNameMode.ALIASES_ONLY, column("a", "b"), column("b", "a")).validate();
    schema(ColumnNameMode.ALIASES_ONLY, column("a", "x"), column("x", "y")).validate();
  }

  @Test
  public void testAliasesOnlyHiddenColumnsClaimNoName() {
    // Columns without aliases are hidden, so their names never collide, even with each other ignoring case
    schema(ColumnNameMode.ALIASES_ONLY, column("a"), column("A")).validate();
    // A dropped column kept without aliases does not block re-adding its name as another column's alias
    schema(ColumnNameMode.ALIASES_ONLY, column("b"), column("b_9", "b")).validate();
    schema(ColumnNameMode.ALIASES_ONLY, column("b"), column("b_9", "B")).validate();
  }

  @Test
  public void testAliasesOnlyVirtualColumnsKeepTheirName() {
    // Virtual columns have no aliases but stay queryable, so an alias still cannot take their name
    Schema schema = schema(ColumnNameMode.ALIASES_ONLY, column("a", "x"));
    BuiltInVirtualColumnDefinitions.addToSchema(schema);
    schema.validate();
    assertInvalid(schema(ColumnNameMode.ALIASES_ONLY, column("a", "$hostName")), "virtual column");
  }

  @Test
  public void testBuildValidatesAliasMode() {
    DimensionFieldSpec fieldSpec = new DimensionFieldSpec("a", DataType.INT, true);
    fieldSpec.setAliases(List.of("$docId"));
    RuntimeException e = expectThrows(RuntimeException.class,
        () -> new Schema.SchemaBuilder().setSchemaName("t").setColumnNameMode(ColumnNameMode.ALIASES_ONLY)
            .addField(fieldSpec).build());
    assertTrue(e.getCause().getMessage().contains("virtual column"), e.getCause().getMessage());
  }

  @Test
  public void testFromString() {
    assertEquals(ColumnNameMode.fromString("NAME_AND_ALIASES"), ColumnNameMode.NAME_AND_ALIASES);
    assertEquals(ColumnNameMode.fromString(" aliases_only "), ColumnNameMode.ALIASES_ONLY);
    assertNull(ColumnNameMode.fromString("ALIASES"));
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

  private static void assertInvalid(Schema schema, String expectedMessagePart) {
    IllegalStateException e = expectThrows(IllegalStateException.class, schema::validate);
    assertTrue(e.getMessage().contains(expectedMessagePart), e.getMessage());
  }
}
