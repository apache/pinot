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
package org.apache.pinot.query.runtime.operator;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.sql.SqlKind;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pinot.common.utils.DataSchema;
import org.apache.pinot.common.utils.DataSchema.ColumnDataType;
import org.apache.pinot.core.data.manager.offline.DimensionTableDataManager;
import org.apache.pinot.core.query.request.ServerQueryRequest;
import org.apache.pinot.core.query.request.context.QueryContext;
import org.apache.pinot.query.planner.logical.RexExpression;
import org.apache.pinot.query.planner.plannode.FilterNode;
import org.apache.pinot.query.planner.plannode.JoinNode;
import org.apache.pinot.query.planner.plannode.PlanNode;
import org.apache.pinot.query.planner.plannode.ProjectNode;
import org.apache.pinot.query.planner.plannode.TableScanNode;
import org.apache.pinot.query.runtime.blocks.MseBlock;
import org.apache.pinot.spi.data.readers.PrimaryKey;
import org.apache.pinot.spi.utils.ByteArray;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


/// Tests [LookupJoinOperator#compileKeyPlan], which decides where each value of the dimension table lookup key comes
/// from, and [LookupJoinOperator#resolveDimensionColumns], which names the dimension table columns that the lookup
/// reads.
///
/// The dimension table is a hash map keyed by the primary key values, so a key is only usable when it holds one value
/// per primary key column, in the order the dimension table schema declares them, and with the type of each column.
/// These tests cover the cases that a query alone cannot reach, such as a null constant and a constant of the wrong
/// type, and run the operator against a mocked dimension table for the join keys that become residual conditions.
/// End-to-end coverage is in `LookupJoin.json`.
public class LookupJoinOperatorTest {
  private static final String TABLE_NAME = "dim_tbl_OFFLINE";

  /// Fact table columns. The dimension table columns of the joined row start after these.
  private static final int FACT_CURRENCY = 0;
  private static final int FACT_RATE_START_DATE = 1;
  private static final int LEFT_COLUMN_SIZE = 2;

  /// Dimension table columns, in the order that the leaf stage reports them. The order is not the primary key order,
  /// which is what makes the key positions worth testing.
  private static final int DIM_CURRENCY = 0;
  private static final int DIM_RATE = 1;
  private static final int DIM_RATE_START_DATE = 2;
  private static final DataSchema DIM_SCHEMA =
      new DataSchema(new String[]{"currency", "rate", "rate_start_date"}, new ColumnDataType[]{
          ColumnDataType.STRING, ColumnDataType.INT, ColumnDataType.LONG
      });
  private static final List<String> PRIMARY_KEY_COLUMNS = List.of("currency", "rate_start_date");

  /// Key positions follow the primary key, not the order of the join condition.
  private static final int KEY_CURRENCY = 0;
  private static final int KEY_RATE_START_DATE = 1;

  @Test
  public void testKeyPositionsFollowPrimaryKeyOrderNotConditionOrder() {
    // ON dim.rate_start_date = fact.rate_start_date AND dim.currency = fact.currency
    LookupJoinOperator.KeyPlan keyPlan = compileKeyPlan(
        List.of(joinKey(FACT_RATE_START_DATE, DIM_RATE_START_DATE), joinKey(FACT_CURRENCY, DIM_CURRENCY)), List.of());

    assertEquals(keyPlan._sources[KEY_CURRENCY], FACT_CURRENCY);
    assertEquals(keyPlan._sources[KEY_RATE_START_DATE], FACT_RATE_START_DATE);
    assertFalse(keyPlan._neverMatches);
  }

  @Test
  public void testConstantBindsPrimaryKeyColumn() {
    // ON dim.currency = 'gbp' AND dim.rate_start_date = fact.rate_start_date
    LookupJoinOperator.KeyPlan keyPlan =
        compileKeyPlan(List.of(joinKey(FACT_RATE_START_DATE, DIM_RATE_START_DATE)),
            List.of(dimEqualsConstant(DIM_CURRENCY, ColumnDataType.STRING, "gbp")));

    assertEquals(keyPlan._sources[KEY_RATE_START_DATE], FACT_RATE_START_DATE);
    assertEquals(keyPlan._constants[KEY_CURRENCY], "gbp");
    assertFalse(keyPlan._neverMatches);
  }

  @Test
  public void testConstantDoesNotReplaceJoinKey() {
    // ON dim.currency = fact.currency AND dim.rate_start_date = fact.rate_start_date AND dim.currency = 'gbp'
    // The join key is not kept anywhere else, so replacing it would silently widen the join. The constant stays a
    // filter that runs after the lookup.
    LookupJoinOperator.KeyPlan keyPlan = compileKeyPlan(
        List.of(joinKey(FACT_CURRENCY, DIM_CURRENCY), joinKey(FACT_RATE_START_DATE, DIM_RATE_START_DATE)),
        List.of(dimEqualsConstant(DIM_CURRENCY, ColumnDataType.STRING, "gbp")));

    assertEquals(keyPlan._sources[KEY_CURRENCY], FACT_CURRENCY);
    assertEquals(keyPlan._sources[KEY_RATE_START_DATE], FACT_RATE_START_DATE);
    assertNull(keyPlan._constants[KEY_CURRENCY]);
  }

  @Test
  public void testConstantOfTheColumnTypeIsAccepted() {
    // ON dim.currency = fact.currency AND dim.rate_start_date = 1
    // The planner coerces the operands of a comparison, so the constant already carries the type of the column.
    LookupJoinOperator.KeyPlan keyPlan = compileKeyPlan(List.of(joinKey(FACT_CURRENCY, DIM_CURRENCY)),
        List.of(dimEqualsConstant(DIM_RATE_START_DATE, ColumnDataType.LONG, 1L)));

    assertEquals(keyPlan._constants[KEY_RATE_START_DATE], 1L);
  }

  @Test
  public void testConstantOfAnotherTypeIsRejected() {
    // PrimaryKey compares values with equals, where an Integer never equals a Long, so a constant of the wrong type
    // misses every row. The planner is expected to have coerced it already.
    IllegalStateException exception = expectThrows(IllegalStateException.class,
        () -> compileKeyPlan(List.of(joinKey(FACT_CURRENCY, DIM_CURRENCY)),
            List.of(dimEqualsConstant(DIM_RATE_START_DATE, ColumnDataType.INT, 1))));
    assertTrue(exception.getMessage().contains("got a constant of stored type: INT"), exception.getMessage());
  }

  @Test
  public void testBigDecimalConstantIsAccepted() {
    // BigDecimal#equals compares the scale, so 1.5 does not match a stored 1.50. A hash join carries the same hazard,
    // so the lookup join accepts the constant rather than singling out one arm of it.
    LookupJoinOperator.KeyPlan keyPlan = compileKeyPlan(DECIMAL_DIM_SCHEMA, List.of("amount"), List.of(),
        List.of(dimEqualsConstant(0, ColumnDataType.BIG_DECIMAL, new BigDecimal("1.5"))));

    assertEquals(keyPlan._constants[0], new BigDecimal("1.5"));
  }

  @Test
  public void testBytesConstantIsRejected() {
    // A dimension table keys on a raw byte[], whose equals and hashCode are identity, so no constant can match it.
    IllegalStateException exception = expectThrows(IllegalStateException.class,
        () -> compileKeyPlan(BYTES_DIM_SCHEMA, List.of("id"), List.of(),
            List.of(dimEqualsConstant(0, ColumnDataType.BYTES, new ByteArray(new byte[]{1, 2})))));
    assertTrue(exception.getMessage().contains("of type BYTES"), exception.getMessage());
  }

  @Test
  public void testNullConstantMakesEveryLookupMiss() {
    // A null never matches a primary key value, so the operator must not run the lookup at all.
    LookupJoinOperator.KeyPlan keyPlan =
        compileKeyPlan(List.of(joinKey(FACT_RATE_START_DATE, DIM_RATE_START_DATE)),
            List.of(dimEqualsConstant(DIM_CURRENCY, ColumnDataType.STRING, null)));

    assertTrue(keyPlan._neverMatches);
  }

  @Test
  public void testSetPredicateDoesNotBindPrimaryKeyColumn() {
    // dim.currency IN ('gbp', 'usd') reaches the operator as a disjunction. A hash lookup cannot read a set of keys,
    // so the primary key column stays open and the join is rejected.
    RexExpression inList = new RexExpression.FunctionCall(ColumnDataType.BOOLEAN, SqlKind.OR.name(),
        List.of(dimEqualsConstant(DIM_CURRENCY, ColumnDataType.STRING, "gbp"),
            dimEqualsConstant(DIM_CURRENCY, ColumnDataType.STRING, "usd")));

    IllegalStateException exception = expectThrows(IllegalStateException.class,
        () -> compileKeyPlan(List.of(joinKey(FACT_RATE_START_DATE, DIM_RATE_START_DATE)), List.of(inList)));
    assertTrue(exception.getMessage().contains("cannot determine primary key columns: [currency]"),
        exception.getMessage());
  }

  @Test
  public void testOpenPrimaryKeyColumnIsRejected() {
    // ON dim.rate_start_date = fact.rate_start_date only. Nothing gives a value for currency.
    IllegalStateException exception = expectThrows(IllegalStateException.class,
        () -> compileKeyPlan(List.of(joinKey(FACT_RATE_START_DATE, DIM_RATE_START_DATE)), List.of()));
    assertTrue(exception.getMessage().contains("cannot determine primary key columns: [currency]"),
        exception.getMessage());
  }

  @Test
  public void testJoinKeyOnNonPrimaryKeyColumnBecomesResidualCondition() {
    // The condition on "rate" is a join key, so it is not in the non-equi conditions. The lookup key has no place for
    // it, so it must run as a filter after the lookup, or the join returns rows that do not match it.
    LookupJoinOperator.KeyPlan keyPlan = compileKeyPlan(List.of(joinKey(FACT_CURRENCY, DIM_CURRENCY),
        joinKey(FACT_RATE_START_DATE, DIM_RATE_START_DATE), joinKey(FACT_RATE_START_DATE, DIM_RATE)), List.of());

    assertEquals(keyPlan._sources[KEY_CURRENCY], FACT_CURRENCY);
    assertEquals(keyPlan._sources[KEY_RATE_START_DATE], FACT_RATE_START_DATE);
    assertEquals(keyPlan._residualConditions, List.of(factEqualsDim(FACT_RATE_START_DATE, DIM_RATE)));
  }

  @Test
  public void testDuplicateJoinKeyOnPrimaryKeyColumnBecomesResidualCondition() {
    // Only the first of the two conditions on currency can build the key. The second one runs as a filter.
    LookupJoinOperator.KeyPlan keyPlan = compileKeyPlan(List.of(joinKey(FACT_CURRENCY, DIM_CURRENCY),
        joinKey(FACT_RATE_START_DATE, DIM_CURRENCY), joinKey(FACT_RATE_START_DATE, DIM_RATE_START_DATE)), List.of());

    assertEquals(keyPlan._sources[KEY_CURRENCY], FACT_CURRENCY);
    assertEquals(keyPlan._sources[KEY_RATE_START_DATE], FACT_RATE_START_DATE);
    assertEquals(keyPlan._residualConditions, List.of(factEqualsDim(FACT_RATE_START_DATE, DIM_CURRENCY)));
  }

  @Test
  public void testJoinKeysOnPrimaryKeyColumnsLeaveNoResidualCondition() {
    LookupJoinOperator.KeyPlan keyPlan = compileKeyPlan(
        List.of(joinKey(FACT_CURRENCY, DIM_CURRENCY), joinKey(FACT_RATE_START_DATE, DIM_RATE_START_DATE)), List.of());

    assertTrue(keyPlan._residualConditions.isEmpty());
  }

  @Test
  public void testOpenPrimaryKeyColumnIsRejectedWithResidualCondition() {
    // ON dim.rate_start_date = fact.rate_start_date AND dim.rate = fact.currency. The residual condition does not give
    // a value for currency.
    IllegalStateException exception = expectThrows(IllegalStateException.class,
        () -> compileKeyPlan(List.of(joinKey(FACT_RATE_START_DATE, DIM_RATE_START_DATE),
            joinKey(FACT_CURRENCY, DIM_RATE)), List.of()));
    assertTrue(exception.getMessage().contains("cannot determine primary key columns: [currency]"),
        exception.getMessage());
  }

  @Test
  public void testJoinKeyOnNonPrimaryKeyBytesColumnIsRejected() {
    // A dimension table returns a non-primary key BYTES value as a raw byte[], which the residual condition cannot
    // compare, so the join fails up front instead of at the first lookup hit.
    IllegalStateException exception = expectThrows(IllegalStateException.class,
        () -> compileKeyPlan(BYTES_PAYLOAD_DIM_SCHEMA, List.of("id"), List.of(joinKey(0, 0), joinKey(1, 1)),
            List.of()));
    assertTrue(exception.getMessage().contains("non-primary key column: payload of type BYTES"),
        exception.getMessage());
  }

  @Test
  public void testDuplicateJoinKeyOnPrimaryKeyBytesColumnBecomesResidualCondition() {
    // A dimension table returns primary key BYTES values as ByteArray, so the residual condition can compare them.
    LookupJoinOperator.KeyPlan keyPlan =
        compileKeyPlan(BYTES_DIM_SCHEMA, List.of("id"), List.of(joinKey(0, 0), joinKey(1, 0)), List.of());

    assertEquals(keyPlan._sources[0], 0);
    assertEquals(keyPlan._residualConditions, List.of(factEqualsDim(1, 0)));
  }

  @Test
  public void testSemiAndAntiJoinsRejectJoinKeyOnNonPrimaryKeyColumn() {
    // SEMI and ANTI joins only probe the dimension table for the key, so a residual condition has nowhere to run.
    for (JoinRelType joinType : List.of(JoinRelType.SEMI, JoinRelType.ANTI)) {
      IllegalStateException exception = expectThrows(IllegalStateException.class,
          () -> compileKeyPlan(joinType, List.of(joinKey(FACT_CURRENCY, DIM_CURRENCY),
              joinKey(FACT_RATE_START_DATE, DIM_RATE_START_DATE), joinKey(FACT_RATE_START_DATE, DIM_RATE))));
      assertTrue(exception.getMessage().contains(
              "Lookup join type: " + joinType + " on dimension table: " + TABLE_NAME
                  + " supports one join key per primary key column only, got a join key on column: rate"),
          exception.getMessage());
    }
  }

  @Test
  public void testSemiAndAntiJoinsRejectDuplicateJoinKeyOnPrimaryKeyColumn() {
    for (JoinRelType joinType : List.of(JoinRelType.SEMI, JoinRelType.ANTI)) {
      IllegalStateException exception = expectThrows(IllegalStateException.class,
          () -> compileKeyPlan(joinType, List.of(joinKey(FACT_CURRENCY, DIM_CURRENCY),
              joinKey(FACT_RATE_START_DATE, DIM_CURRENCY), joinKey(FACT_RATE_START_DATE, DIM_RATE_START_DATE))));
      assertTrue(exception.getMessage().contains(
              "Lookup join type: " + joinType + " on dimension table: " + TABLE_NAME
                  + " supports one join key per primary key column only, got a join key on column: currency"),
          exception.getMessage());
    }
  }

  @Test
  public void testSemiJoinOnPrimaryKeyColumnsIsAccepted() {
    LookupJoinOperator.KeyPlan keyPlan = compileKeyPlan(JoinRelType.SEMI,
        List.of(joinKey(FACT_CURRENCY, DIM_CURRENCY), joinKey(FACT_RATE_START_DATE, DIM_RATE_START_DATE)));

    assertEquals(keyPlan._sources[KEY_CURRENCY], FACT_CURRENCY);
    assertTrue(keyPlan._residualConditions.isEmpty());
  }

  @Test
  public void testInnerJoinAppliesJoinKeyOnNonPrimaryKeyColumn() {
    // ON dim.currency = fact.currency AND dim.rate_start_date = fact.rate_start_date AND dim.rate = fact.amount
    List<Object[]> rows = runOperator(JoinRelType.INNER, NON_PRIMARY_KEY_JOIN_LEFT_KEYS,
        NON_PRIMARY_KEY_JOIN_RIGHT_KEYS);

    assertEquals(rows.size(), 1);
    assertEquals(rows.get(0), new Object[]{"gbp", 1L, 125, "gbp", "gbp", 125, 1L});
  }

  @Test
  public void testLeftJoinAppliesJoinKeyOnNonPrimaryKeyColumn() {
    // The usd row finds its dimension row, but the rate does not match the amount, so it is null-padded like the eur
    // row that finds no dimension row at all.
    List<Object[]> rows = runOperator(JoinRelType.LEFT, NON_PRIMARY_KEY_JOIN_LEFT_KEYS,
        NON_PRIMARY_KEY_JOIN_RIGHT_KEYS);

    assertEquals(rows.size(), 3);
    assertEquals(rows.get(0), new Object[]{"gbp", 1L, 125, "gbp", "gbp", 125, 1L});
    assertEquals(rows.get(1), new Object[]{"usd", 1L, 99, "gbp", null, null, null});
    assertEquals(rows.get(2), new Object[]{"eur", 1L, 0, "eur", null, null, null});
  }

  @Test
  public void testInnerJoinAppliesDuplicateJoinKeyOnPrimaryKeyColumn() {
    // ON dim.currency = fact.currency AND dim.rate_start_date = fact.rate_start_date
    // AND dim.currency = fact.alt_currency
    List<Object[]> rows = runOperator(JoinRelType.INNER, DUPLICATE_PRIMARY_KEY_JOIN_LEFT_KEYS,
        DUPLICATE_PRIMARY_KEY_JOIN_RIGHT_KEYS);

    assertEquals(rows.size(), 1);
    assertEquals(rows.get(0), new Object[]{"gbp", 1L, 125, "gbp", "gbp", 125, 1L});
  }

  @Test
  public void testLeftJoinAppliesDuplicateJoinKeyOnPrimaryKeyColumn() {
    // The usd row finds its dimension row through fact.currency, but fact.alt_currency is gbp, so it is null-padded.
    List<Object[]> rows = runOperator(JoinRelType.LEFT, DUPLICATE_PRIMARY_KEY_JOIN_LEFT_KEYS,
        DUPLICATE_PRIMARY_KEY_JOIN_RIGHT_KEYS);

    assertEquals(rows.size(), 3);
    assertEquals(rows.get(0), new Object[]{"gbp", 1L, 125, "gbp", "gbp", 125, 1L});
    assertEquals(rows.get(1), new Object[]{"usd", 1L, 99, "gbp", null, null, null});
    assertEquals(rows.get(2), new Object[]{"eur", 1L, 0, "eur", null, null, null});
  }

  @Test
  public void testSemiJoinOperatorRejectsJoinKeyOnNonPrimaryKeyColumn() {
    IllegalStateException exception = expectThrows(IllegalStateException.class,
        () -> runOperator(JoinRelType.SEMI, NON_PRIMARY_KEY_JOIN_LEFT_KEYS, NON_PRIMARY_KEY_JOIN_RIGHT_KEYS));
    assertTrue(exception.getMessage().contains("got a join key on column: rate"), exception.getMessage());
  }

  @Test
  public void testMissingPrimaryKeyColumnsAreRejected() {
    IllegalStateException exception = expectThrows(IllegalStateException.class,
        () -> compileKeyPlan(DIM_SCHEMA, List.of(), List.of(joinKey(FACT_RATE_START_DATE, DIM_RATE_START_DATE)),
            List.of()));
    assertTrue(exception.getMessage().contains("Failed to find primary key columns"), exception.getMessage());
  }

  @Test
  public void testDimensionColumnsOfTableScan() {
    assertEquals(LookupJoinOperator.resolveDimensionColumns(tableScan(), TABLE_NAME),
        new String[]{"currency", "rate", "rate_start_date"});
  }

  @Test
  public void testDimensionColumnsFollowProjectInputRefsNotOutputNames() {
    // SELECT rate_start_date AS currency, currency AS rate, rate_start_date AS rate_start_date0. The projection
    // reorders the scan columns, prunes "rate" and repeats "rate_start_date", and every output name except the last
    // is another table column.
    DataSchema projectSchema = new DataSchema(new String[]{"currency", "rate", "rate_start_date0"},
        new ColumnDataType[]{ColumnDataType.LONG, ColumnDataType.STRING, ColumnDataType.LONG});
    ProjectNode project = new ProjectNode(0, projectSchema, PlanNode.NodeHint.EMPTY, List.of(tableScan()),
        List.of(new RexExpression.InputRef(DIM_RATE_START_DATE), new RexExpression.InputRef(DIM_CURRENCY),
            new RexExpression.InputRef(DIM_RATE_START_DATE)));
    assertEquals(LookupJoinOperator.resolveDimensionColumns(project, TABLE_NAME),
        new String[]{"rate_start_date", "currency", "rate_start_date"});
  }

  @Test
  public void testDimensionColumnsRejectComputedProject() {
    DataSchema projectSchema = new DataSchema(new String[]{"literal"}, new ColumnDataType[]{ColumnDataType.INT});
    ProjectNode project = new ProjectNode(0, projectSchema, PlanNode.NodeHint.EMPTY, List.of(tableScan()),
        List.of(new RexExpression.Literal(ColumnDataType.INT, 1)));
    IllegalStateException exception = expectThrows(IllegalStateException.class,
        () -> LookupJoinOperator.resolveDimensionColumns(project, TABLE_NAME));
    assertTrue(exception.getMessage().contains("must project columns only"), exception.getMessage());
  }

  @Test
  public void testDimensionColumnsRejectProjectOverFilter() {
    FilterNode filter = new FilterNode(0, DIM_SCHEMA, PlanNode.NodeHint.EMPTY, List.of(tableScan()),
        new RexExpression.Literal(ColumnDataType.BOOLEAN, 1));
    ProjectNode project = new ProjectNode(0, DIM_SCHEMA, PlanNode.NodeHint.EMPTY, List.of(filter),
        List.of(new RexExpression.InputRef(DIM_CURRENCY), new RexExpression.InputRef(DIM_RATE),
            new RexExpression.InputRef(DIM_RATE_START_DATE)));
    IllegalStateException exception = expectThrows(IllegalStateException.class,
        () -> LookupJoinOperator.resolveDimensionColumns(project, TABLE_NAME));
    assertTrue(exception.getMessage().contains("must be a Project over a TableScan"), exception.getMessage());
  }

  @Test
  public void testKeyBindsTheTableColumnBehindAnAlias() {
    // SELECT currency AS rate, rate AS currency, rate_start_date FROM dim_tbl, joined
    // ON dim.rate = fact.currency AND dim.rate_start_date = fact.rate_start_date. The output name "rate" is the table
    // column "currency", so matching output names against the primary key would reject the condition.
    DataSchema aliasedSchema = new DataSchema(new String[]{"rate", "currency", "rate_start_date"},
        new ColumnDataType[]{ColumnDataType.STRING, ColumnDataType.INT, ColumnDataType.LONG});
    JoinNode node = new JoinNode(0, aliasedSchema, PlanNode.NodeHint.EMPTY, List.of(), JoinRelType.INNER,
        List.of(FACT_CURRENCY, FACT_RATE_START_DATE), List.of(0, 2), List.of(), JoinNode.JoinStrategy.LOOKUP);
    LookupJoinOperator.KeyPlan keyPlan = LookupJoinOperator.compileKeyPlan(node, TABLE_NAME, PRIMARY_KEY_COLUMNS,
        aliasedSchema, DIM_SCHEMA.getColumnNames(), LEFT_COLUMN_SIZE);
    assertEquals(keyPlan._sources[KEY_CURRENCY], FACT_CURRENCY);
    assertEquals(keyPlan._sources[KEY_RATE_START_DATE], FACT_RATE_START_DATE);
  }

  @Test
  public void testConstantBindsTheTableColumnBehindAnAlias() {
    // SELECT currency AS rate, rate AS currency, rate_start_date FROM dim_tbl, joined
    // ON dim.rate = 'gbp' AND dim.rate_start_date = fact.rate_start_date. The constant pass must also match the table
    // column "currency" behind the output name "rate", or the condition leaves the currency key position open.
    DataSchema aliasedSchema = new DataSchema(new String[]{"rate", "currency", "rate_start_date"},
        new ColumnDataType[]{ColumnDataType.STRING, ColumnDataType.INT, ColumnDataType.LONG});
    JoinNode node = new JoinNode(0, aliasedSchema, PlanNode.NodeHint.EMPTY, List.of(), JoinRelType.INNER,
        List.of(FACT_RATE_START_DATE), List.of(2), List.of(dimEqualsConstant(0, ColumnDataType.STRING, "gbp")),
        JoinNode.JoinStrategy.LOOKUP);
    LookupJoinOperator.KeyPlan keyPlan = LookupJoinOperator.compileKeyPlan(node, TABLE_NAME, PRIMARY_KEY_COLUMNS,
        aliasedSchema, DIM_SCHEMA.getColumnNames(), LEFT_COLUMN_SIZE);
    assertEquals(keyPlan._constants[KEY_CURRENCY], "gbp");
    assertEquals(keyPlan._sources[KEY_RATE_START_DATE], FACT_RATE_START_DATE);
    assertFalse(keyPlan._neverMatches);
  }

  @Test
  public void testDimensionColumnsMustMatchRightSchema() {
    JoinNode node = new JoinNode(0, DIM_SCHEMA, PlanNode.NodeHint.EMPTY, List.of(), JoinRelType.INNER,
        List.of(FACT_CURRENCY), List.of(DIM_CURRENCY), List.of(), JoinNode.JoinStrategy.LOOKUP);
    IllegalStateException exception = expectThrows(IllegalStateException.class,
        () -> LookupJoinOperator.compileKeyPlan(node, TABLE_NAME, PRIMARY_KEY_COLUMNS, DIM_SCHEMA,
            new String[]{"currency"}, LEFT_COLUMN_SIZE));
    assertTrue(exception.getMessage().contains("resolved 1 dimension columns for a right input of 3 columns"),
        exception.getMessage());
  }

  /// Fact table columns of the operator tests. The dimension table columns of the joined row start after these.
  private static final DataSchema OPERATOR_FACT_SCHEMA =
      new DataSchema(new String[]{"currency", "rate_start_date", "amount", "alt_currency"}, new ColumnDataType[]{
          ColumnDataType.STRING, ColumnDataType.LONG, ColumnDataType.INT, ColumnDataType.STRING
      });
  private static final DataSchema OPERATOR_RESULT_SCHEMA = new DataSchema(
      new String[]{"currency", "rate_start_date", "amount", "alt_currency", "currency0", "rate", "rate_start_date0"},
      new ColumnDataType[]{
          ColumnDataType.STRING, ColumnDataType.LONG, ColumnDataType.INT, ColumnDataType.STRING,
          ColumnDataType.STRING, ColumnDataType.INT, ColumnDataType.LONG
      });
  private static final String OPERATOR_TABLE_NAME = "lookupJoinOperatorTest_dim_tbl_OFFLINE";
  /// Dimension table rows by primary key (currency, rate_start_date), with the values in [#DIM_SCHEMA] order.
  private static final Map<PrimaryKey, Object[]> DIM_ROWS = Map.of(
      new PrimaryKey(new Object[]{"gbp", 1L}), new Object[]{"gbp", 125, 1L},
      new PrimaryKey(new Object[]{"usd", 1L}), new Object[]{"usd", 100, 1L});
  /// Fact rows: a full match, a row whose lookup hits but whose extra join key does not match, and a lookup miss.
  private static final Object[][] FACT_ROWS = {
      {"gbp", 1L, 125, "gbp"},
      {"usd", 1L, 99, "gbp"},
      {"eur", 1L, 0, "eur"}
  };
  private static final List<Integer> NON_PRIMARY_KEY_JOIN_LEFT_KEYS = List.of(0, 1, 2);
  private static final List<Integer> NON_PRIMARY_KEY_JOIN_RIGHT_KEYS = List.of(DIM_CURRENCY, DIM_RATE_START_DATE,
      DIM_RATE);
  private static final List<Integer> DUPLICATE_PRIMARY_KEY_JOIN_LEFT_KEYS = List.of(0, 1, 3);
  private static final List<Integer> DUPLICATE_PRIMARY_KEY_JOIN_RIGHT_KEYS = List.of(DIM_CURRENCY,
      DIM_RATE_START_DATE, DIM_CURRENCY);

  @BeforeClass
  public void registerDimensionTable() {
    DimensionTableDataManager dimensionTable = mock(DimensionTableDataManager.class);
    when(dimensionTable.getPrimaryKeyColumns()).thenReturn(PRIMARY_KEY_COLUMNS);
    when(dimensionTable.containsKey(any(PrimaryKey.class))).thenAnswer(
        invocation -> DIM_ROWS.containsKey(invocation.<PrimaryKey>getArgument(0)));
    when(dimensionTable.lookupValues(any(PrimaryKey.class), any(String[].class))).thenAnswer(invocation -> {
      Object[] row = DIM_ROWS.get(invocation.<PrimaryKey>getArgument(0));
      if (row == null) {
        return null;
      }
      String[] columns = invocation.getArgument(1);
      Object[] values = new Object[columns.length];
      for (int i = 0; i < columns.length; i++) {
        values[i] = row[List.of(DIM_SCHEMA.getColumnNames()).indexOf(columns[i])];
      }
      return values;
    });
    DimensionTableDataManager.registerDimensionTable(OPERATOR_TABLE_NAME, dimensionTable);
  }

  /// Runs a lookup join of [#FACT_ROWS] against [#DIM_ROWS] and returns the joined rows.
  private static List<Object[]> runOperator(JoinRelType joinType, List<Integer> leftKeys, List<Integer> rightKeys) {
    QueryContext queryContext = mock(QueryContext.class);
    when(queryContext.getTableName()).thenReturn(OPERATOR_TABLE_NAME);
    ServerQueryRequest request = mock(ServerQueryRequest.class);
    when(request.getQueryContext()).thenReturn(queryContext);
    LeafOperator rightInput = mock(LeafOperator.class);
    when(rightInput.getRequests()).thenReturn(List.of(request));
    when(rightInput.getDataSchema()).thenReturn(DIM_SCHEMA);

    BlockListMultiStageOperator.Builder leftInputBuilder =
        new BlockListMultiStageOperator.Builder(OPERATOR_FACT_SCHEMA);
    for (Object[] factRow : FACT_ROWS) {
      leftInputBuilder.addRow(factRow);
    }
    MultiStageOperator leftInput = leftInputBuilder.buildWithEos();
    DataSchema resultSchema = joinType.projectsRight() ? OPERATOR_RESULT_SCHEMA : OPERATOR_FACT_SCHEMA;
    JoinNode node = new JoinNode(0, resultSchema, PlanNode.NodeHint.EMPTY, List.of(tableScan(), tableScan()),
        joinType, leftKeys, rightKeys, List.of(), JoinNode.JoinStrategy.LOOKUP);
    LookupJoinOperator operator = new LookupJoinOperator(OperatorTestUtil.getNoTracingContext(), leftInput,
        OPERATOR_FACT_SCHEMA, rightInput, node);

    List<Object[]> rows = new ArrayList<>();
    MseBlock block = operator.nextBlock();
    while (!block.isEos()) {
      rows.addAll(((MseBlock.Data) block).asRowHeap().getRows());
      block = operator.nextBlock();
    }
    return rows;
  }

  private static TableScanNode tableScan() {
    return new TableScanNode(0, DIM_SCHEMA, PlanNode.NodeHint.EMPTY, List.of(), "dim_tbl",
        List.of(DIM_SCHEMA.getColumnNames()));
  }

  private static final DataSchema DECIMAL_DIM_SCHEMA =
      new DataSchema(new String[]{"amount"}, new ColumnDataType[]{ColumnDataType.BIG_DECIMAL});
  private static final DataSchema BYTES_DIM_SCHEMA =
      new DataSchema(new String[]{"id"}, new ColumnDataType[]{ColumnDataType.BYTES});
  private static final DataSchema BYTES_PAYLOAD_DIM_SCHEMA = new DataSchema(new String[]{"id", "payload"},
      new ColumnDataType[]{ColumnDataType.INT, ColumnDataType.BYTES});

  /// A join key, as the pair of column ids that Calcite splits a `fact_column = dim_column` condition into.
  private static Pair<Integer, Integer> joinKey(int factColumnId, int dimColumnId) {
    return Pair.of(factColumnId, dimColumnId);
  }

  private static LookupJoinOperator.KeyPlan compileKeyPlan(List<Pair<Integer, Integer>> joinKeys,
      List<RexExpression> nonEquiConditions) {
    return compileKeyPlan(JoinRelType.INNER, DIM_SCHEMA, PRIMARY_KEY_COLUMNS, joinKeys, nonEquiConditions);
  }

  private static LookupJoinOperator.KeyPlan compileKeyPlan(JoinRelType joinType,
      List<Pair<Integer, Integer>> joinKeys) {
    return compileKeyPlan(joinType, DIM_SCHEMA, PRIMARY_KEY_COLUMNS, joinKeys, List.of());
  }

  private static LookupJoinOperator.KeyPlan compileKeyPlan(DataSchema dimSchema, List<String> primaryKeyColumns,
      List<Pair<Integer, Integer>> joinKeys, List<RexExpression> nonEquiConditions) {
    return compileKeyPlan(JoinRelType.INNER, dimSchema, primaryKeyColumns, joinKeys, nonEquiConditions);
  }

  private static LookupJoinOperator.KeyPlan compileKeyPlan(JoinRelType joinType, DataSchema dimSchema,
      List<String> primaryKeyColumns, List<Pair<Integer, Integer>> joinKeys, List<RexExpression> nonEquiConditions) {
    List<Integer> leftKeys = new ArrayList<>(joinKeys.size());
    List<Integer> rightKeys = new ArrayList<>(joinKeys.size());
    for (Pair<Integer, Integer> joinKey : joinKeys) {
      leftKeys.add(joinKey.getLeft());
      rightKeys.add(joinKey.getRight());
    }
    JoinNode node =
        new JoinNode(0, dimSchema, PlanNode.NodeHint.EMPTY, List.of(), joinType, leftKeys, rightKeys,
            nonEquiConditions, JoinNode.JoinStrategy.LOOKUP);
    return LookupJoinOperator.compileKeyPlan(node, TABLE_NAME, primaryKeyColumns, dimSchema, dimSchema.getColumnNames(),
        LEFT_COLUMN_SIZE);
  }

  /// Builds the `fact_column = dim_column` residual condition of a join key. Like the non-equi conditions, it indexes
  /// the joined row.
  private static RexExpression factEqualsDim(int factColumnId, int dimColumnId) {
    return new RexExpression.FunctionCall(ColumnDataType.BOOLEAN, SqlKind.EQUALS.name(),
        List.of(new RexExpression.InputRef(factColumnId), new RexExpression.InputRef(LEFT_COLUMN_SIZE + dimColumnId)));
  }

  /// Builds a `dim_column = constant` condition. Non-equi conditions index the joined row, so the dimension table
  /// columns start at [#LEFT_COLUMN_SIZE].
  private static RexExpression dimEqualsConstant(int dimColumnId, ColumnDataType dataType, @Nullable Object value) {
    return new RexExpression.FunctionCall(ColumnDataType.BOOLEAN, SqlKind.EQUALS.name(),
        List.of(new RexExpression.InputRef(LEFT_COLUMN_SIZE + dimColumnId),
            new RexExpression.Literal(dataType, value)));
  }
}
