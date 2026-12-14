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
package org.apache.pinot.common.config.provider;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.pinot.spi.data.BuiltInVirtualColumnDefinitions;
import org.apache.pinot.spi.data.ColumnNameMode;
import org.apache.pinot.spi.data.DimensionFieldSpec;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.exception.BadQueryRequestException;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


/// Tests [ColumnNameResolver] in each [ColumnNameMode], with and without case-insensitive lookup.
public class ColumnNameResolverTest {

  @Test
  public void testNameModeMatchesLegacyColumnNameMap() {
    // Aliases are ignored, and lookups use the legacy map
    Schema schema = schema(ColumnNameMode.NAME, column("Foo", "x"), column("bar"));

    ColumnNameResolver ignoreCase = ColumnNameResolver.create(schema, true);
    assertEquals(ignoreCase.getColumnNameMap(), legacyColumnNameMap(schema, true));
    assertEquals(ignoreCase.resolve("foo"), "Foo");
    assertEquals(ignoreCase.resolve("FOO"), "Foo");
    assertEquals(ignoreCase.resolve("$docId"), "$docId");
    assertNull(ignoreCase.resolve("x"));
    assertEquals(ignoreCase.getDisplayName("Foo"), "Foo");
    assertTrue(ignoreCase.getQueryNameMap().isEmpty());
    assertTrue(ignoreCase.getDisplayNameMap().isEmpty());

    ColumnNameResolver caseSensitive = ColumnNameResolver.create(schema, false);
    assertEquals(caseSensitive.getColumnNameMap(), legacyColumnNameMap(schema, false));
    assertEquals(caseSensitive.resolve("Foo"), "Foo");
    assertNull(caseSensitive.resolve("foo"));
  }

  @Test
  public void testUnknownModeBehavesAsName()
      throws Exception {
    Schema schema = Schema.fromString("{\"schemaName\":\"t\",\"columnNameMode\":\"SOME_FUTURE_MODE\","
        + "\"dimensionFieldSpecs\":[{\"name\":\"a\",\"dataType\":\"INT\",\"aliases\":[\"x\"]}]}");
    ColumnNameResolver resolver = ColumnNameResolver.create(schema, true);
    assertEquals(resolver.getColumnNameMode(), ColumnNameMode.NAME);
    assertEquals(resolver.resolve("a"), "a");
    assertNull(resolver.resolve("x"));
    // Kept so query engines can reject queries on it
    assertEquals(resolver.getUnrecognizedColumnNameMode(), "SOME_FUTURE_MODE");
    assertSame(resolver.getSchema(), schema);
    assertNull(ColumnNameResolver.create(schema(ColumnNameMode.ALIASES_OVERRIDE, column("a", "x")), true)
        .getUnrecognizedColumnNameMode());
  }

  /// A schema change breaks queries when a name that resolved before no longer resolves, or resolves to another column
  @Test
  public void testChangedQueryNames() {
    Schema name = schema(ColumnNameMode.NAME, column("a", "x"), column("b"));
    Schema nameAndAliases = schema(ColumnNameMode.NAME_AND_ALIASES, column("a", "x"), column("b"));
    Schema override = schema(ColumnNameMode.ALIASES_OVERRIDE, column("a", "x"), column("b"));
    // Adding names is compatible: aliases in NAME mode are not query names, and NAME_AND_ALIASES keeps every name
    assertChangedQueryNames(name, nameAndAliases, List.of());
    assertChangedQueryNames(name, schema(ColumnNameMode.NAME_AND_ALIASES, column("a", "x", "y"), column("b", "z")),
        List.of());
    assertChangedQueryNames(override, schema(ColumnNameMode.ALIASES_OVERRIDE, column("a", "x", "y"), column("b")),
        List.of());
    // Physical names come back
    assertChangedQueryNames(override, nameAndAliases, List.of());
    // A name aliases replace stops resolving
    assertChangedQueryNames(name, override, List.of("a"));
    assertChangedQueryNames(nameAndAliases, override, List.of("a"));
    assertChangedQueryNames(override, schema(ColumnNameMode.ALIASES_OVERRIDE, column("a", "x"), column("b", "y")),
        List.of("b"));
    // Aliases removed, renamed or moved to another column
    assertChangedQueryNames(override, name, List.of("x"));
    assertChangedQueryNames(override, schema(ColumnNameMode.ALIASES_OVERRIDE, column("a", "y"), column("b")),
        List.of("x"));
    assertChangedQueryNames(override, schema(ColumnNameMode.ALIASES_OVERRIDE, column("a"), column("b", "x")),
        List.of("b", "x"));
    // Swapping two names
    Schema swapped = schema(ColumnNameMode.ALIASES_OVERRIDE, column("a", "b"), column("b", "a"));
    assertChangedQueryNames(name, swapped, List.of("a", "b"));
    assertChangedQueryNames(swapped, name, List.of("a", "b"));
    // A dropped column is reported on its own
    assertChangedQueryNames(override, schema(ColumnNameMode.ALIASES_OVERRIDE, column("b")), List.of());
    // Case follows the cluster setting
    Schema upperCase = schema(ColumnNameMode.ALIASES_OVERRIDE, column("a", "X"), column("b"));
    assertTrue(ColumnNameResolver.getChangedQueryNames(override, upperCase, true).isEmpty());
    assertEquals(ColumnNameResolver.getChangedQueryNames(override, upperCase, false), List.of("x"));
  }

  private static void assertChangedQueryNames(Schema oldSchema, Schema newSchema, List<String> expected) {
    for (boolean ignoreCase : new boolean[]{false, true}) {
      assertEquals(ColumnNameResolver.getChangedQueryNames(oldSchema, newSchema, ignoreCase), expected,
          oldSchema.getColumnNameMode() + " -> " + newSchema.getColumnNameMode() + " (ignoreCase: " + ignoreCase + ")");
    }
  }

  @Test
  public void testNameAndAliases() {
    Schema schema = schema(ColumnNameMode.NAME_AND_ALIASES, column("a", "a.b", "Old Name"), column("c"));
    ColumnNameResolver resolver = ColumnNameResolver.create(schema, true);

    assertEquals(resolver.resolve("a"), "a");
    assertEquals(resolver.resolve("a.b"), "a");
    assertEquals(resolver.resolve("Old Name"), "a");
    assertEquals(resolver.resolve("old name"), "a");
    assertEquals(resolver.resolve("C"), "c");
    assertEquals(resolver.resolve("$docId"), "$docId");
    assertNull(resolver.resolve("unknown"));

    // Shown by name
    assertEquals(resolver.getDisplayName("a"), "a");
    assertTrue(resolver.getDisplayNameMap().isEmpty());
    // The legacy map has no aliases
    assertEquals(resolver.getColumnNameMap(), legacyColumnNameMap(schema, true));
  }

  @Test
  public void testAliasesOverride() {
    // A swap: `a` is now called `b` and `b` is now called `a`
    Schema schema = schema(ColumnNameMode.ALIASES_OVERRIDE, column("a", "b"), column("b", "a", "older"), column("c"));
    ColumnNameResolver resolver = ColumnNameResolver.create(schema, true);

    assertEquals(resolver.resolve("b"), "a");
    assertEquals(resolver.resolve("a"), "b");
    assertEquals(resolver.resolve("older"), "b");
    assertEquals(resolver.getQueryNameMap().get("b"), "a");
    // `c` has no aliases, so it keeps its name, as virtual columns do
    assertEquals(resolver.resolve("c"), "c");
    assertEquals(resolver.resolve("C"), "c");
    assertEquals(resolver.resolve("$docId"), "$docId");
    assertEquals(resolver.resolve("$DOCID"), "$docId");

    // Shown by the first alias, or by name without aliases
    assertEquals(resolver.getDisplayName("a"), "b");
    assertEquals(resolver.getDisplayName("b"), "a");
    assertEquals(resolver.getDisplayName("c"), "c");
    assertEquals(resolver.getDisplayNameMap(), Map.of("a", "b", "b", "a"));
  }

  @Test
  public void testAliasesOverrideName() {
    // After a rename, the old name no longer resolves
    Schema schema = schema(ColumnNameMode.ALIASES_OVERRIDE, column("user_id_7", "user.id"), column("c"));
    ColumnNameResolver resolver = ColumnNameResolver.create(schema, true);
    assertEquals(resolver.resolve("user.id"), "user_id_7");
    assertNull(resolver.resolve("user_id_7"));
    assertEquals(resolver.resolve("c"), "c");
  }

  @Test
  public void testAliasEqualToNameOfColumnWithoutAliasesIsAmbiguous() {
    // A new column takes the name `b` of a column without aliases; validation rejects this schema
    Schema schema = schema(ColumnNameMode.ALIASES_OVERRIDE, column("b"), column("b_9", "b"));
    ColumnNameResolver resolver = ColumnNameResolver.create(schema, true);
    BadQueryRequestException e = expectThrows(BadQueryRequestException.class, () -> resolver.resolve("b"));
    assertTrue(e.getMessage().contains("[b, b_9]"), e.getMessage());
  }

  @Test
  public void testExactMatchFirst() {
    // Names that differ only in case fail validation on a case-insensitive cluster; the resolver must still pick the
    // exact match
    Schema schema = schema(ColumnNameMode.NAME_AND_ALIASES, column("a", "Foo"), column("b", "foo"));
    ColumnNameResolver resolver = ColumnNameResolver.create(schema, true);
    assertEquals(resolver.resolve("Foo"), "a");
    assertEquals(resolver.resolve("foo"), "b");

    // Only the case-insensitive fallback is ambiguous
    BadQueryRequestException e = expectThrows(BadQueryRequestException.class, () -> resolver.resolve("FOO"));
    assertTrue(e.getMessage().contains("ambiguous") && e.getMessage().contains("[a, b]"), e.getMessage());
  }

  @Test
  public void testExactDuplicateIsAmbiguous() {
    Schema schema = schema(ColumnNameMode.ALIASES_OVERRIDE, column("a", "x"), column("b", "x"));
    ColumnNameResolver resolver = ColumnNameResolver.create(schema, false);
    expectThrows(BadQueryRequestException.class, () -> resolver.resolve("x"));
    assertFalse(resolver.getQueryNameMap().containsKey("x"));
  }

  @Test
  public void testQueryNameSpelling() {
    ColumnNameResolver resolver =
        ColumnNameResolver.create(schema(ColumnNameMode.ALIASES_OVERRIDE, column("a", "User.Id"), column("Cc")), true);
    assertEquals(resolver.getQueryNameSpelling("User.Id"), "User.Id");
    assertEquals(resolver.getQueryNameSpelling("USER.ID"), "User.Id");
    assertEquals(resolver.getQueryNameSpelling("$DOCID"), "$docId");
    assertEquals(resolver.getQueryNameSpelling("cc"), "Cc");
    assertNull(resolver.getQueryNameSpelling("a"));

    // NAME mode: the physical name
    ColumnNameResolver nameMode = ColumnNameResolver.create(schema(ColumnNameMode.NAME, column("Foo")), true);
    assertEquals(nameMode.getQueryNameSpelling("FOO"), "Foo");
  }

  @Test
  public void testCaseSensitiveHasNoFallback() {
    Schema schema = schema(ColumnNameMode.NAME_AND_ALIASES, column("a", "Foo"), column("b", "foo"));
    ColumnNameResolver resolver = ColumnNameResolver.create(schema, false);
    assertEquals(resolver.resolve("Foo"), "a");
    assertEquals(resolver.resolve("foo"), "b");
    assertNull(resolver.resolve("FOO"));
  }

  /// On a case-sensitive cluster, aliases that differ only in case name different columns, and an alias can hold a
  /// name a column cannot have
  @Test
  public void testAliasesOverrideOnACaseSensitiveCluster() {
    Schema schema = schema(ColumnNameMode.ALIASES_OVERRIDE, column("a", "Amount"), column("b", "amount"),
        column("order_id", "Order Id"));
    schema.validateQueryNames(false);
    ColumnNameResolver resolver = ColumnNameResolver.create(schema, false);
    assertEquals(resolver.resolve("Amount"), "a");
    assertEquals(resolver.resolve("amount"), "b");
    assertEquals(resolver.resolve("Order Id"), "order_id");
    assertNull(resolver.resolve("AMOUNT"));
    assertNull(resolver.resolve("order id"));
    assertNull(resolver.resolve("order_id"));
    assertEquals(resolver.getDisplayName("a"), "Amount");
    assertEquals(resolver.getDisplayName("b"), "amount");

    // Once the cluster ignores case, each exact spelling still resolves, and other spellings are ambiguous
    ColumnNameResolver ignoringCase = ColumnNameResolver.create(schema, true);
    assertEquals(ignoringCase.resolve("Amount"), "a");
    assertEquals(ignoringCase.resolve("amount"), "b");
    assertEquals(ignoringCase.resolve("order id"), "order_id");
    BadQueryRequestException e = expectThrows(BadQueryRequestException.class, () -> ignoringCase.resolve("AMOUNT"));
    assertTrue(e.getMessage().contains("ambiguous") && e.getMessage().contains("[a, b]"), e.getMessage());
  }

  @Test
  public void testStaticTableCacheExposesResolver() {
    Schema schema = schema(ColumnNameMode.ALIASES_OVERRIDE, column("a", "x"));
    StaticTableCache tableCache = new StaticTableCache(List.of(), List.of(schema), null, true);
    ColumnNameResolver resolver = tableCache.getColumnNameResolver("t");
    assertEquals(resolver.resolve("X"), "a");
    assertEquals(tableCache.getColumnNameMap("t"), resolver.getColumnNameMap());
    assertNull(tableCache.getColumnNameResolver("unknown"));
  }

  private static DimensionFieldSpec column(String name, String... aliases) {
    DimensionFieldSpec fieldSpec = new DimensionFieldSpec(name, DataType.STRING, true);
    fieldSpec.setAliases(List.of(aliases));
    return fieldSpec;
  }

  /// Builds an unvalidated schema with the built-in virtual columns, as the table cache sees it.
  private static Schema schema(ColumnNameMode mode, FieldSpec... fieldSpecs) {
    Schema schema = new Schema();
    schema.setSchemaName("t");
    schema.setColumnNameMode(mode);
    for (FieldSpec fieldSpec : fieldSpecs) {
      schema.addField(fieldSpec);
    }
    BuiltInVirtualColumnDefinitions.addToSchema(schema);
    return schema;
  }

  /// The column name map as the table caches built it before the resolver existed.
  private static Map<String, String> legacyColumnNameMap(Schema schema, boolean ignoreCase) {
    Map<String, String> columnNameMap = new HashMap<>();
    for (String columnName : schema.getColumnNames()) {
      columnNameMap.put(ignoreCase ? columnName.toLowerCase() : columnName, columnName);
    }
    return columnNameMap;
  }
}
