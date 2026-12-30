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
package org.apache.pinot.query.runtime.operator.join;

import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.pinot.core.data.table.Key;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.assertj.core.api.Assertions.assertThat;


public class LookupTableTest {

  @DataProvider(name = "lookupTableProvider")
  public Object[][] provideLookupTables() {
    return new Object[][]{
        {new IntLookupTable(), "IntLookupTable"},
        {new LongLookupTable(), "LongLookupTable"},
        {new FloatLookupTable(), "FloatLookupTable"},
        {new DoubleLookupTable(), "DoubleLookupTable"},
        {new ObjectLookupTable(), "ObjectLookupTable"}
    };
  }

  @Test(dataProvider = "lookupTableProvider")
  public void testEmptyTable(LookupTable table, String tableName) {
    // Empty table should have unique keys by default
    assertThat(table.isKeysUnique()).as(tableName + " should start with unique keys").isTrue();

    // Lookup on empty table should return null
    assertThat(table.lookup(getTestKey(table, 1)))
        .as(tableName + " lookup should return null for empty table")
        .isNull();

    // ContainsKey on empty table should return false
    assertThat(table.containsKey(getTestKey(table, 1)))
        .as(tableName + " containsKey should return false for empty table")
        .isFalse();

    // EntrySet should be empty
    assertThat(table.entrySet()).as(tableName + " entrySet should be empty").isEmpty();

    // Finish should work on empty table
    table.finish();
  }

  @Test(dataProvider = "lookupTableProvider")
  public void testSingleRowUniqueKey(LookupTable table, String tableName) {
    Object[] row1 = {"value1", 100, 1.5};
    Object key1 = getTestKey(table, 1);

    table.addRow(key1, row1);
    table.finish();

    // Should still be unique
    assertThat(table.isKeysUnique()).as(tableName + " should remain unique with single row").isTrue();

    // Should contain the key
    assertThat(table.containsKey(key1)).as(tableName + " should contain the added key").isTrue();

    // Lookup should return the row directly (not as list)
    Object result = table.lookup(key1);
    assertThat(result)
        .as(tableName + " lookup should not return null")
        .isNotNull()
        .as(tableName + " lookup should return Object[] for unique keys")
        .isInstanceOf(Object[].class)
        .as(tableName + " lookup should return the exact row")
        .isEqualTo(row1);

    // Should not contain other keys
    assertThat(table.containsKey(getTestKey(table, 2))).as(tableName + " should not contain non-added keys").isFalse();

    // EntrySet should have one entry
    Set<Map.Entry<Object, Object>> entries = table.entrySet();
    assertThat(entries).as(tableName + " entrySet should have exactly one entry").hasSize(1);
  }

  @Test(dataProvider = "lookupTableProvider")
  public void testMultipleRowsUniqueKeys(LookupTable table, String tableName) {
    Object[] row1 = {"value1", 100, 1.5};
    Object[] row2 = {"value2", 200, 2.5};
    Object[] row3 = {"value3", 300, 3.5};

    Object key1 = getTestKey(table, 1);
    Object key2 = getTestKey(table, 2);
    Object key3 = getTestKey(table, 3);

    table.addRow(key1, row1);
    table.addRow(key2, row2);
    table.addRow(key3, row3);
    table.finish();

    // Should remain unique
    assertThat(table.isKeysUnique()).as(tableName + " should remain unique with multiple unique keys").isTrue();

    // Should contain all keys
    assertThat(table.containsKey(key1)).as(tableName + " should contain key1").isTrue();
    assertThat(table.containsKey(key2)).as(tableName + " should contain key2").isTrue();
    assertThat(table.containsKey(key3)).as(tableName + " should contain key3").isTrue();

    // Lookups should return correct rows
    assertThat(table.lookup(key1)).as(tableName + " should return correct row for key1").isEqualTo(row1);
    assertThat(table.lookup(key2)).as(tableName + " should return correct row for key2").isEqualTo(row2);
    assertThat(table.lookup(key3)).as(tableName + " should return correct row for key3").isEqualTo(row3);

    // EntrySet should have three entries
    assertThat(table.entrySet()).as(tableName + " entrySet should have three entries").hasSize(3);
  }

  @Test(dataProvider = "lookupTableProvider")
  public void testDuplicateKeys(LookupTable table, String tableName) {
    Object[] row1 = {"value1", 100, 1.5};
    Object[] row2 = {"value2", 200, 2.5};
    Object[] row3 = {"value3", 300, 3.5};

    Object key1 = getTestKey(table, 1);

    table.addRow(key1, row1);
    table.addRow(key1, row2);  // Duplicate key
    table.addRow(key1, row3);  // Another duplicate
    table.finish();

    // Should no longer be unique
    assertThat(table.isKeysUnique()).as(tableName + " should not be unique with duplicate keys").isFalse();

    // Should contain the key
    assertThat(table.containsKey(key1)).as(tableName + " should contain the duplicated key").isTrue();

    // Lookup should return a list of rows
    Object result = table.lookup(key1);
    assertThat(result)
        .as(tableName + " lookup should not return null for duplicate keys")
        .isNotNull()
        .as(tableName + " lookup should return List for duplicate keys")
        .isInstanceOf(List.class);

    @SuppressWarnings("unchecked")
    List<Object[]> resultList = (List<Object[]>) result;
    assertThat(resultList)
        .as(tableName + " should return all three rows in order for duplicate key")
        .containsExactly(row1, row2, row3);

    // EntrySet should have one entry (the key) with list value
    Set<Map.Entry<Object, Object>> entries = table.entrySet();
    assertThat(entries).as(tableName + " entrySet should have one entry for duplicate keys").hasSize(1);
  }

  @Test(dataProvider = "lookupTableProvider")
  public void testMixedUniqueAndDuplicateKeys(LookupTable table, String tableName) {
    Object[] row1 = {"value1", 100, 1.5};
    Object[] row2 = {"value2", 200, 2.5};
    Object[] row3 = {"value3", 300, 3.5};
    Object[] row4 = {"value4", 400, 4.5};

    Object key1 = getTestKey(table, 1);
    Object key2 = getTestKey(table, 2);

    table.addRow(key1, row1);
    table.addRow(key2, row2);    // Unique key
    table.addRow(key1, row3);    // Duplicate of key1
    table.addRow(key1, row4);    // Another duplicate of key1
    table.finish();

    // Should not be unique
    assertThat(table.isKeysUnique()).as(tableName + " should not be unique with mixed keys").isFalse();

    // Should contain both keys
    assertThat(table.containsKey(key1)).as(tableName + " should contain duplicated key").isTrue();
    assertThat(table.containsKey(key2)).as(tableName + " should contain unique key").isTrue();

    // Key1 should return a list
    Object result1 = table.lookup(key1);
    assertThat(result1).as(tableName + " should return List for duplicate key").isInstanceOf(List.class);
    @SuppressWarnings("unchecked")
    List<Object[]> resultList1 = (List<Object[]>) result1;
    assertThat(resultList1).as(tableName + " should return three rows for duplicate key").hasSize(3);

    // Key2 should return a single-element list (due to finish() converting single rows to lists when not unique)
    Object result2 = table.lookup(key2);
    assertThat(result2)
        .as(tableName + " should return List for unique key when table has duplicates")
        .isInstanceOf(List.class);
    @SuppressWarnings("unchecked")
    List<Object[]> resultList2 = (List<Object[]>) result2;
    assertThat(resultList2).as(tableName + " should return one row for unique key").containsExactly(row2);

    // EntrySet should have two entries
    assertThat(table.entrySet()).as(tableName + " entrySet should have two entries").hasSize(2);
  }

  @Test(dataProvider = "lookupTableProvider")
  public void testNullKeyHandling(LookupTable table, String tableName) {
    Object[] row1 = {"value1", 100, 1.5};
    Object[] row2 = {"value2", 200, 2.5};

    Object key1 = getTestKey(table, 1);

    // Add normal row
    table.addRow(key1, row1);

    // Add row with null key - should be ignored
    table.addRow(null, row2);

    table.finish();

    // Should remain unique since null key is ignored
    assertThat(table.isKeysUnique()).as(tableName + " should remain unique when null keys are ignored").isTrue();

    // Should contain the non-null key
    assertThat(table.containsKey(key1)).as(tableName + " should contain non-null key").isTrue();

    // Should not contain null key
    assertThat(table.containsKey(null)).as(tableName + " should not contain null key").isFalse();

    // Lookup with null should return null
    assertThat(table.lookup(null)).as(tableName + " lookup with null key should return null").isNull();

    // Normal lookup should work
    assertThat(table.lookup(key1)).as(tableName + " should return correct row for non-null key").isEqualTo(row1);

    // EntrySet should have only one entry (null key ignored)
    assertThat(table.entrySet()).as(tableName + " entrySet should have one entry (null ignored)").hasSize(1);
  }

  @Test(dataProvider = "lookupTableProvider")
  public void testFinishBehaviorWithUniqueKeys(LookupTable table, String tableName) {
    Object[] row1 = {"value1", 100, 1.5};
    Object[] row2 = {"value2", 200, 2.5};

    Object key1 = getTestKey(table, 1);
    Object key2 = getTestKey(table, 2);

    table.addRow(key1, row1);
    table.addRow(key2, row2);

    // Before finish, should be unique
    assertThat(table.isKeysUnique()).as(tableName + " should be unique before finish").isTrue();

    table.finish();

    // After finish with unique keys, should still be unique and return Object[] directly
    assertThat(table.isKeysUnique()).as(tableName + " should remain unique after finish").isTrue();

    Object result1 = table.lookup(key1);
    Object result2 = table.lookup(key2);

    assertThat(result1)
        .as(tableName + " should return Object[] for unique keys after finish")
        .isInstanceOf(Object[].class);
    assertThat(result2)
        .as(tableName + " should return Object[] for unique keys after finish")
        .isInstanceOf(Object[].class);

    assertThat(result1).as(tableName + " should return correct row after finish").isEqualTo(row1);
    assertThat(result2).as(tableName + " should return correct row after finish").isEqualTo(row2);
  }

  @Test(dataProvider = "lookupTableProvider")
  public void testFinishBehaviorWithDuplicateKeys(LookupTable table, String tableName) {
    Object[] row1 = {"value1", 100, 1.5};
    Object[] row2 = {"value2", 200, 2.5};
    Object[] row3 = {"value3", 300, 3.5};

    Object key1 = getTestKey(table, 1);
    Object key2 = getTestKey(table, 2);

    table.addRow(key1, row1);
    table.addRow(key2, row2);
    table.addRow(key1, row3);  // Create duplicate

    // Before finish, should not be unique
    assertThat(table.isKeysUnique()).as(tableName + " should not be unique before finish with duplicates").isFalse();

    table.finish();

    // After finish, should still not be unique
    assertThat(table.isKeysUnique()).as(tableName + " should remain non-unique after finish").isFalse();

    // All lookups should return Lists after finish with duplicates
    Object result1 = table.lookup(key1);
    Object result2 = table.lookup(key2);

    assertThat(result1).as(tableName + " should return List for duplicate key after finish").isInstanceOf(List.class);
    assertThat(result2)
        .as(tableName + " should return List for unique key after finish when table has duplicates")
        .isInstanceOf(List.class);

    @SuppressWarnings("unchecked")
    List<Object[]> resultList1 = (List<Object[]>) result1;
    @SuppressWarnings("unchecked")
    List<Object[]> resultList2 = (List<Object[]>) result2;

    assertThat(resultList1).as(tableName + " should return two rows for duplicate key").hasSize(2);
    assertThat(resultList2).as(tableName + " should return one row for unique key").hasSize(1);
  }

  @Test
  public void testObjectLookupTableWithComplexKeys() {
    ObjectLookupTable table = new ObjectLookupTable();

    // Test with composite keys (Key objects)
    Key compositeKey1 = new Key(new Object[]{"string1", 100});
    Key compositeKey2 = new Key(new Object[]{"string2", 200});
    Key compositeKey3 = new Key(new Object[]{"string1", 100}); // Same as compositeKey1

    Object[] row1 = {"value1", 1.0};
    Object[] row2 = {"value2", 2.0};
    Object[] row3 = {"value3", 3.0};

    table.addRow(compositeKey1, row1);
    table.addRow(compositeKey2, row2);
    table.addRow(compositeKey3, row3); // Should be treated as duplicate of compositeKey1

    table.finish();

    // Should not be unique due to duplicate composite keys
    assertThat(table.isKeysUnique())
        .as("ObjectLookupTable should not be unique with duplicate composite keys")
        .isFalse();

    // Should contain the composite keys
    assertThat(table.containsKey(compositeKey1)).as("Should contain first composite key").isTrue();
    assertThat(table.containsKey(compositeKey2)).as("Should contain second composite key").isTrue();
    assertThat(table.containsKey(compositeKey3)).as("Should contain third composite key (same as first)").isTrue();

    // Lookup for duplicate key should return list
    Object result1 = table.lookup(compositeKey1);
    assertThat(result1).as("Should return List for duplicate composite key").isInstanceOf(List.class);
    @SuppressWarnings("unchecked")
    List<Object[]> resultList1 = (List<Object[]>) result1;
    assertThat(resultList1).as("Should return two rows for duplicate composite key").hasSize(2);

    // Lookup for unique key should return single-element list
    Object result2 = table.lookup(compositeKey2);
    assertThat(result2)
        .as("Should return List for unique composite key when table has duplicates")
        .isInstanceOf(List.class);
    @SuppressWarnings("unchecked")
    List<Object[]> resultList2 = (List<Object[]>) result2;
    assertThat(resultList2).as("Should return one row for unique composite key").hasSize(1);
  }

  @Test
  public void testObjectLookupTableWithStringKeys() {
    ObjectLookupTable table = new ObjectLookupTable();

    Object[] row1 = {"value1", 100};
    Object[] row2 = {"value2", 200};
    Object[] row3 = {"value3", 300};

    table.addRow("key1", row1);
    table.addRow("key2", row2);
    table.addRow("key1", row3); // Duplicate string key

    table.finish();

    assertThat(table.isKeysUnique()).as("ObjectLookupTable should not be unique with duplicate string keys").isFalse();

    assertThat(table.containsKey("key1")).as("Should contain key1").isTrue();
    assertThat(table.containsKey("key2")).as("Should contain key2").isTrue();

    Object result1 = table.lookup("key1");
    assertThat(result1).as("Should return List for duplicate string key").isInstanceOf(List.class);
    @SuppressWarnings("unchecked")
    List<Object[]> resultList1 = (List<Object[]>) result1;
    assertThat(resultList1).as("Should return two rows for duplicate string key").hasSize(2);
  }

  @Test
  public void testIntLookupTableSpecifics() {
    IntLookupTable table = new IntLookupTable();

    Object[] row1 = {"value1", 100};
    Object[] row2 = {"value2", 200};

    table.addRow(42, row1);
    table.addRow(84, row2);
    table.finish();

    assertThat(table.isKeysUnique()).as("IntLookupTable should be unique").isTrue();
    assertThat(table.size()).as("IntLookupTable size should be 2").isEqualTo(2);

    assertThat(table.containsKey(42)).as("Should contain int key 42").isTrue();
    assertThat(table.containsKey(84)).as("Should contain int key 84").isTrue();
    assertThat(table.containsKey(99)).as("Should not contain int key 99").isFalse();

    assertThat(table.lookup(42)).as("Should return correct row for int key 42").isEqualTo(row1);
    assertThat(table.lookup(84)).as("Should return correct row for int key 84").isEqualTo(row2);
    assertThat(table.lookup(99)).as("Should return null for non-existent int key").isNull();
  }

  @Test
  public void testLongLookupTableSpecifics() {
    LongLookupTable table = new LongLookupTable();

    Object[] row1 = {"value1", 100};
    Object[] row2 = {"value2", 200};

    table.addRow(42L, row1);
    table.addRow(84L, row2);
    table.finish();

    assertThat(table.isKeysUnique()).as("LongLookupTable should be unique").isTrue();
    assertThat(table.size()).as("LongLookupTable size should be 2").isEqualTo(2);

    assertThat(table.containsKey(42L)).as("Should contain long key 42L").isTrue();
    assertThat(table.containsKey(84L)).as("Should contain long key 84L").isTrue();
    assertThat(table.containsKey(99L)).as("Should not contain long key 99L").isFalse();
  }

  @Test
  public void testFloatLookupTableSpecifics() {
    FloatLookupTable table = new FloatLookupTable();

    Object[] row1 = {"value1", 100};
    Object[] row2 = {"value2", 200};

    table.addRow(42.5f, row1);
    table.addRow(84.7f, row2);
    table.finish();

    assertThat(table.isKeysUnique()).as("FloatLookupTable should be unique").isTrue();
    assertThat(table.size()).as("FloatLookupTable size should be 2").isEqualTo(2);

    assertThat(table.containsKey(42.5f)).as("Should contain float key 42.5f").isTrue();
    assertThat(table.containsKey(84.7f)).as("Should contain float key 84.7f").isTrue();
    assertThat(table.containsKey(99.9f)).as("Should not contain float key 99.9f").isFalse();
  }

  @Test
  public void testDoubleLookupTableSpecifics() {
    DoubleLookupTable table = new DoubleLookupTable();

    Object[] row1 = {"value1", 100};
    Object[] row2 = {"value2", 200};

    table.addRow(42.5, row1);
    table.addRow(84.7, row2);
    table.finish();

    assertThat(table.isKeysUnique()).as("DoubleLookupTable should be unique").isTrue();
    assertThat(table.size()).as("DoubleLookupTable size should be 2").isEqualTo(2);

    assertThat(table.containsKey(42.5)).as("Should contain double key 42.5").isTrue();
    assertThat(table.containsKey(84.7)).as("Should contain double key 84.7").isTrue();
    assertThat(table.containsKey(99.9)).as("Should not contain double key 99.9").isFalse();
  }

  @Test
  public void testObjectLookupTableSize() {
    ObjectLookupTable table = new ObjectLookupTable();

    Object[] row1 = {"value1", 100};
    Object[] row2 = {"value2", 200};

    table.addRow("key1", row1);
    table.addRow("key2", row2);
    table.finish();

    assertThat(table.size()).as("ObjectLookupTable size should be 2").isEqualTo(2);
  }

  /// Helper method to get appropriate test keys for different lookup table types
  private Object getTestKey(LookupTable table, int index) {
    if (table instanceof IntLookupTable) {
      return index;
    } else if (table instanceof LongLookupTable) {
      return (long) index;
    } else if (table instanceof FloatLookupTable) {
      return (float) index + 0.5f;
    } else if (table instanceof DoubleLookupTable) {
      return (double) index + 0.5;
    } else if (table instanceof ObjectLookupTable) {
      return "key" + index;
    } else {
      throw new IllegalArgumentException("Unknown lookup table type: " + table.getClass());
    }
  }
}
