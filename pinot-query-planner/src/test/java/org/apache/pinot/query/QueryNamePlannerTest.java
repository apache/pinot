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
package org.apache.pinot.query;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.pinot.common.catalog.DerivedQueryNameRecordType;
import org.apache.pinot.common.catalog.QueryNameRecordType;
import org.apache.pinot.common.catalog.QueryNameRowType;
import org.apache.pinot.common.config.provider.ColumnNameResolver;
import org.apache.pinot.query.catalog.PinotTable;
import org.apache.pinot.query.planner.physical.DispatchablePlanFragment;
import org.apache.pinot.query.planner.physical.DispatchableSubPlan;
import org.apache.pinot.query.planner.plannode.MailboxReceiveNode;
import org.apache.pinot.query.planner.plannode.MailboxSendNode;
import org.apache.pinot.query.planner.plannode.PlanNode;
import org.apache.pinot.query.planner.plannode.WindowNode;
import org.apache.pinot.query.type.TypeFactory;
import org.apache.pinot.spi.data.ColumnNameMode;
import org.apache.pinot.spi.data.Schema;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;


/// Planning of multi-stage queries on a table whose schema resolves aliases (see [ColumnNameMode]). Query results are
/// covered by `QueryNameQueryRunnerTest` in pinot-query-runtime.
///
/// Table `a` is partitioned by its physical column `col2`. Here its schema is [ColumnNameMode#ALIASES_OVERRIDE] with
/// `col1` and `col2` swapped, so the query name `col1` refers to the partition column. Its other columns have no
/// aliases and keep their names.
public class QueryNamePlannerTest {
  private QueryEnvironment _queryEnvironment;

  @BeforeClass
  public void setUp() {
    Schema schema = QueryEnvironmentTestBase.getSchemaBuilder("a").setColumnNameMode(ColumnNameMode.ALIASES_OVERRIDE)
        .build();
    schema.getFieldSpecFor("col1").setAliases(List.of("col2"));
    schema.getFieldSpecFor("col2").setAliases(List.of("col1"));
    Map<String, Schema> schemas = new HashMap<>(QueryEnvironmentTestBase.TABLE_SCHEMAS);
    schemas.put("a_REALTIME", schema);
    _queryEnvironment = QueryEnvironmentTestBase.getQueryEnvironment(3, 1, 2, schemas,
        QueryEnvironmentTestBase.SERVER1_SEGMENTS, QueryEnvironmentTestBase.SERVER2_SEGMENTS,
        QueryEnvironmentTestBase.PARTITIONED_SEGMENTS_MAP);
  }

  /// The partition key of the table options, like the partition column of the table config, is a physical column
  /// name.
  @Test
  public void testPartitionKeyIsAPhysicalColumn() {
    String tableOptions =
        " /*+ tableOptions(partition_function='hashcode', partition_key='col2', partition_size='4') */";
    assertTrue(windowInputSendNode("SELECT col2, SUM(col3) OVER (PARTITION BY col1) FROM a" + tableOptions)
        .isPrePartitioned());
    assertFalse(windowInputSendNode("SELECT col1, SUM(col3) OVER (PARTITION BY col2) FROM a" + tableOptions)
        .isPrePartitioned());
  }

  /// Same with the partition key taken from the table's partition info.
  @Test
  public void testInferredPartitionKeyIsAPhysicalColumn() {
    String options = "SET inferPartitionHint=true; ";
    assertTrue(windowInputSendNode(options + "SELECT col2, SUM(col3) OVER (PARTITION BY col1) FROM a")
        .isPrePartitioned());
    assertFalse(windowInputSendNode(options + "SELECT col1, SUM(col3) OVER (PARTITION BY col2) FROM a")
        .isPrePartitioned());
  }

  /// Same with the physical optimizer, which takes the partition column from the table's partition info: grouping by
  /// the query name of the partition column needs no exchange between the scan and the aggregation, while grouping by
  /// the other swapped name does
  @Test
  public void testPhysicalOptimizerPartitionColumnIsAPhysicalColumn() {
    String options = "SET usePhysicalOptimizer=true; ";
    int partitionedStages =
        _queryEnvironment.planQuery(options + "SELECT col1, COUNT(*) FROM a GROUP BY col1").getQueryStages().size();
    int shuffledStages =
        _queryEnvironment.planQuery(options + "SELECT col2, COUNT(*) FROM a GROUP BY col2").getQueryStages().size();
    assertTrue(partitionedStages < shuffledStages, partitionedStages + " stages, shuffled: " + shuffledStages);
  }

  /// Calcite's type cache treats row types with equal type strings as the same type, so the row types of two versions
  /// of a table whose aliases are swapped must differ in their type string. With the same fields (sorted by display
  /// name, of the same type), a hash of the query names could be equal: here it was for `a` and `e`.
  @Test
  public void testRowTypesOfSwappedAliasesDiffer() {
    Schema before = QueryEnvironmentTestBase.getSchemaBuilder("t").setColumnNameMode(ColumnNameMode.ALIASES_OVERRIDE)
        .build();
    before.getFieldSpecFor("col1").setAliases(List.of("a"));
    before.getFieldSpecFor("col2").setAliases(List.of("e"));
    Schema after = QueryEnvironmentTestBase.getSchemaBuilder("t").setColumnNameMode(ColumnNameMode.ALIASES_OVERRIDE)
        .build();
    after.getFieldSpecFor("col1").setAliases(List.of("e"));
    after.getFieldSpecFor("col2").setAliases(List.of("a"));
    RelDataType beforeRowType = new PinotTable(before, false, ColumnNameResolver.create(before, true))
        .getRowType(TypeFactory.INSTANCE);
    RelDataType afterRowType = new PinotTable(after, false, ColumnNameResolver.create(after, true))
        .getRowType(TypeFactory.INSTANCE);
    assertEquals(beforeRowType.getFieldList(), afterRowType.getFieldList());
    assertNotEquals(beforeRowType.getFullTypeString(), afterRowType.getFullTypeString());
    assertNotEquals(beforeRowType, afterRowType);
    assertEquals(((QueryNameRecordType) afterRowType).getFieldByQueryName("a").getName(), "a");
    assertEquals(((QueryNameRecordType) afterRowType).getPhysicalColumnName("a"), "col2");
    // The same schema gives the same type string
    assertEquals(new PinotTable(after, false, ColumnNameResolver.create(after, true)).getRowType(TypeFactory.INSTANCE)
        .getFullTypeString(), afterRowType.getFullTypeString());
  }

  @Test
  public void testRowTypeIsNotAPlainRecordType() {
    Schema schema = QueryEnvironmentTestBase.getSchemaBuilder("t").setColumnNameMode(ColumnNameMode.NAME_AND_ALIASES)
        .build();
    schema.getFieldSpecFor("col1").setAliases(List.of("x"));
    ColumnNameResolver resolver = ColumnNameResolver.create(schema, true);
    RelDataType rowType = new PinotTable(schema, false, resolver).getRowType(TypeFactory.INSTANCE);
    assertTrue(rowType instanceof QueryNameRecordType);
    RelDataType plainRowType = TypeFactory.INSTANCE.createStructType(rowType.getFieldList());
    assertEquals(plainRowType.getFieldList(), rowType.getFieldList());
    // Calcite's type cache must not use one for the other
    assertNotEquals(plainRowType, rowType);

    QueryNameRecordType queryNameRowType = (QueryNameRecordType) rowType;
    assertEquals(queryNameRowType.getFieldByQueryName("X").getName(), "col1");
    assertEquals(queryNameRowType.getPhysicalColumnName("col1"), "col1");

    // NAME mode keeps the plain row type
    Schema nameMode = QueryEnvironmentTestBase.getSchemaBuilder("u").build();
    assertFalse(new PinotTable(nameMode, false, ColumnNameResolver.create(nameMode, true))
        .getRowType(TypeFactory.INSTANCE) instanceof QueryNameRecordType);
  }

  /// The row type of a copy of the columns with `*` carries their other query names, and is not a plain record type
  @Test
  public void testDerivedRowTypeCarriesQueryNames() {
    Schema schema = QueryEnvironmentTestBase.getSchemaBuilder("t").setColumnNameMode(ColumnNameMode.NAME_AND_ALIASES)
        .build();
    schema.getFieldSpecFor("col1").setAliases(List.of("x"));
    QueryNameRecordType tableRowType = (QueryNameRecordType) new PinotTable(schema, false,
        ColumnNameResolver.create(schema, true)).getRowType(TypeFactory.INSTANCE);
    RelDataTypeField col1 = tableRowType.getField("col1", true, false);
    assertEquals(tableRowType.getQueryNamesOtherThanFieldName(col1), List.of("x"));
    assertEquals(tableRowType.getQueryNamesOtherThanFieldName(tableRowType.getField("col2", true, false)), List.of());

    RelDataType plainRowType = TypeFactory.INSTANCE.createStructType(tableRowType.getFieldList());
    List<List<String>> queryNames = new ArrayList<>();
    for (RelDataTypeField field : tableRowType.getFieldList()) {
      queryNames.add(tableRowType.getQueryNamesOtherThanFieldName(field));
    }
    RelDataType rowType = DerivedQueryNameRecordType.create(plainRowType, queryNames, true);
    assertTrue(rowType instanceof DerivedQueryNameRecordType);
    assertEquals(rowType.getFieldList(), plainRowType.getFieldList());
    // Calcite's type cache must not use one for the other
    assertNotEquals(rowType, plainRowType);
    DerivedQueryNameRecordType derivedRowType = (DerivedQueryNameRecordType) rowType;
    assertEquals(derivedRowType.getFieldByQueryName("x").getName(), "col1");
    assertEquals(derivedRowType.getFieldByQueryName("X").getName(), "col1");
    assertEquals(derivedRowType.getFieldByQueryName("col2").getName(), "col2");
    assertNull(derivedRowType.getFieldByQueryName("y"));
    // Matching case only
    assertNull(((QueryNameRowType) DerivedQueryNameRecordType.create(plainRowType, queryNames, false))
        .getFieldByQueryName("X"));

    // A copy without other query names keeps the plain row type, as does a name that is a field name, or that an
    // earlier field carries
    List<List<String>> noQueryNames = new ArrayList<>();
    for (RelDataTypeField field : plainRowType.getFieldList()) {
      noQueryNames.add(field.getName().equals("col3") ? List.of("col2") : List.of());
    }
    assertSame(DerivedQueryNameRecordType.create(plainRowType, noQueryNames, true), plainRowType);
    List<List<String>> repeatedQueryNames = new ArrayList<>();
    for (int i = 0; i < plainRowType.getFieldCount(); i++) {
      repeatedQueryNames.add(List.of("x"));
    }
    DerivedQueryNameRecordType firstWins =
        (DerivedQueryNameRecordType) DerivedQueryNameRecordType.create(plainRowType, repeatedQueryNames, true);
    assertEquals(firstWins.getFieldByQueryName("x"), plainRowType.getFieldList().get(0));
    assertEquals(firstWins.getQueryNamesOtherThanFieldName(plainRowType.getFieldList().get(1)), List.of());
  }

  /// A schema in the default mode keeps the row type it had before the mode existed, even when it has aliases, for
  /// either case setting and with or without virtual columns.
  @Test
  public void testDefaultModeKeepsTheRowType() {
    Schema schema = QueryEnvironmentTestBase.getSchemaBuilder("t").build();
    schema.getFieldSpecFor("col1").setAliases(List.of("col2"));
    schema.getFieldSpecFor("col2").setAliases(List.of("col1"));
    schema.getFieldSpecFor("col3").setAliases(List.of("amount"));
    for (boolean ignoreCase : new boolean[]{false, true}) {
      for (boolean excludeVirtualColumns : new boolean[]{false, true}) {
        ColumnNameResolver resolver = ColumnNameResolver.create(schema, ignoreCase);
        RelDataType rowType =
            new PinotTable(schema, excludeVirtualColumns, resolver).getRowType(TypeFactory.INSTANCE);
        RelDataType legacyRowType = new PinotTable(schema, excludeVirtualColumns).getRowType(TypeFactory.INSTANCE);
        assertFalse(rowType instanceof QueryNameRecordType);
        assertEquals(rowType, legacyRowType);
        assertEquals(rowType.getFieldNames(), legacyRowType.getFieldNames());
      }
    }
  }

  private MailboxSendNode windowInputSendNode(String sql) {
    DispatchableSubPlan plan = _queryEnvironment.planQuery(sql);
    WindowNode window = null;
    for (DispatchablePlanFragment fragment : plan.getQueryStages()) {
      window = findNode(fragment.getPlanFragment().getFragmentRoot(), WindowNode.class);
      if (window != null) {
        break;
      }
    }
    assertNotNull(window, sql);
    MailboxReceiveNode receiveNode = findNode(window, MailboxReceiveNode.class);
    assertNotNull(receiveNode, sql);
    return (MailboxSendNode) plan.getQueryStageMap().get(receiveNode.getSenderStageId()).getPlanFragment()
        .getFragmentRoot();
  }

  @Nullable
  private static <T extends PlanNode> T findNode(PlanNode node, Class<T> type) {
    if (type.isInstance(node)) {
      return type.cast(node);
    }
    for (PlanNode input : node.getInputs()) {
      T result = findNode(input, type);
      if (result != null) {
        return result;
      }
    }
    return null;
  }
}
