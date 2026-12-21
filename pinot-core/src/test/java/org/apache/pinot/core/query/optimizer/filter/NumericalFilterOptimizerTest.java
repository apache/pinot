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
package org.apache.pinot.core.query.optimizer.filter;

import java.util.List;
import org.apache.pinot.common.request.Expression;
import org.apache.pinot.common.request.Literal;
import org.apache.pinot.common.request.PinotQuery;
import org.apache.pinot.common.utils.request.RequestUtils;
import org.apache.pinot.core.query.optimizer.QueryOptimizer;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.sql.FilterKind;
import org.apache.pinot.sql.parsers.CalciteSqlParser;
import org.testng.Assert;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;


public class NumericalFilterOptimizerTest {
  private static final QueryOptimizer OPTIMIZER = new QueryOptimizer();
  private static final Schema SCHEMA =
      new Schema.SchemaBuilder().setSchemaName("testTable").addSingleValueDimension("intColumn", FieldSpec.DataType.INT)
          .addSingleValueDimension("longColumn", FieldSpec.DataType.LONG)
          .addSingleValueDimension("floatColumn", FieldSpec.DataType.FLOAT)
          .addSingleValueDimension("doubleColumn", FieldSpec.DataType.DOUBLE)
          .addSingleValueDimension("stringColumn", FieldSpec.DataType.STRING)
          .addSingleValueDimension("bytesColumn", FieldSpec.DataType.BYTES)
          .addMultiValueDimension("mvIntColumn", FieldSpec.DataType.INT).build();

  @Test
  public void testEqualsRewrites() {
    // Test int column equals valid decimal value. "intColumn = 5.0" should have been rewritten to "intColumn = 5"
    // since 5.0 converts to integer value without any loss of information.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn = 5.0"),
        "Expression(type:FUNCTION, functionCall:Function(operator:EQUALS, operands:[Expression(type:IDENTIFIER, "
            + "identifier:Identifier(name:intColumn)), Expression(type:LITERAL, literal:<Literal longValue:5>)]))");

    // Test a query containing NOT operator
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE NOT intColumn = 5.0"),
        "Expression(type:FUNCTION, functionCall:Function(operator:NOT, operands:[Expression(type:FUNCTION, "
            + "functionCall:Function(operator:EQUALS, operands:[Expression(type:IDENTIFIER, identifier:Identifier"
            + "(name:intColumn)), Expression(type:LITERAL, literal:<Literal longValue:5>)]))]))");

    // Test int column equals invalid decimal value.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn = 5.5"),
        "Expression(type:LITERAL, literal:<Literal boolValue:false>)");

    // Test int column not equals valid decimal value.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn != 5.0"),
        "Expression(type:FUNCTION, functionCall:Function(operator:NOT_EQUALS, operands:[Expression(type:IDENTIFIER, "
            + "identifier:Identifier(name:intColumn)), Expression(type:LITERAL, literal:<Literal longValue:5>)]))");

    // Test int column not equals invalid decimal value.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn != 5.5"),
        "Expression(type:LITERAL, literal:<Literal boolValue:true>)");

    // Test int column equals out of domain value.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn = 5000000000"),
        "Expression(type:LITERAL, literal:<Literal boolValue:false>)");

    // Test int column not equals out of domain value.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn != 5000000000"),
        "Expression(type:LITERAL, literal:<Literal boolValue:true>)");

    // Test long column equals valid decimal value. "longColumn = 5.0" should be rewritten to "longColumn = 5" since 5.0
    // converts to long value without any loss of information.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE longColumn = 5.0"),
        "Expression(type:FUNCTION, functionCall:Function(operator:EQUALS, operands:[Expression(type:IDENTIFIER, "
            + "identifier:Identifier(name:longColumn)), Expression(type:LITERAL, literal:<Literal longValue:5>)]))");

    // Test long column equals invalid decimal value. "longColumn = 5.5" should have been rewritten to "false" literal
    // since an LONG column can never have a decimal value.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE longColumn = 5.5"),
        "Expression(type:LITERAL, literal:<Literal boolValue:false>)");

    // Test long column with valid decimal value. "longColumn = 5.5" should have been rewritten to "false" literal since
    // LONG column can never have a decimal value.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE longColumn != 5.0"),
        "Expression(type:FUNCTION, functionCall:Function(operator:NOT_EQUALS, operands:[Expression(type:IDENTIFIER, "
            + "identifier:Identifier(name:longColumn)), Expression(type:LITERAL, literal:<Literal longValue:5>)]))");

    // Test long column not equals invalid decimal value.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE longColumn != 5.5"),
        "Expression(type:LITERAL, literal:<Literal boolValue:true>)");

    // Test float column equals valid int value.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE floatColumn = 5"),
        "Expression(type:FUNCTION, functionCall:Function(operator:EQUALS, operands:[Expression(type:IDENTIFIER, "
            + "identifier:Identifier(name:floatColumn)), Expression(type:LITERAL, literal:<Literal intValue:5>)"
            + "]))");

    // Test float column not equals valid int value
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE floatColumn != 5"),
        "Expression(type:FUNCTION, functionCall:Function(operator:NOT_EQUALS, operands:[Expression(type:IDENTIFIER, "
            + "identifier:Identifier(name:floatColumn)), Expression(type:LITERAL, literal:<Literal intValue:5>)"
            + "]))");

    // Test float column equals invalid long value.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE floatColumn = " + Long.MAX_VALUE),
        "Expression(type:LITERAL, literal:<Literal boolValue:false>)");

    // Test float column not equals invalid long value
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE floatColumn != " + Long.MAX_VALUE),
        "Expression(type:LITERAL, literal:<Literal boolValue:true>)");

    // test double column equals valid int value.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE doubleColumn = 5"),
        "Expression(type:FUNCTION, functionCall:Function(operator:EQUALS, operands:[Expression(type:IDENTIFIER, "
            + "identifier:Identifier(name:doubleColumn)), Expression(type:LITERAL, literal:<Literal intValue:5>)"
            + "]))");

    // Test double column not equals valid int value.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE doubleColumn != 5"),
        "Expression(type:FUNCTION, functionCall:Function(operator:NOT_EQUALS, operands:[Expression(type:IDENTIFIER, "
            + "identifier:Identifier(name:doubleColumn)), Expression(type:LITERAL, literal:<Literal intValue:5>)"
            + "]))");

    // Test double column equals invalid long value.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE doubleColumn = " + Long.MAX_VALUE),
        "Expression(type:LITERAL, literal:<Literal boolValue:false>)");

    // Test double column not equals invalid long value
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE doubleColumn != " + Long.MAX_VALUE),
        "Expression(type:LITERAL, literal:<Literal boolValue:true>)");
  }

  @Test
  public void testRangeRewrites() {

    // Test INT column with DOUBLE value greater than Integer.MAX_VALUE.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn > 3000000000.0"),
        "Expression(type:LITERAL, literal:<Literal boolValue:false>)");

    // Test INT column with DOUBLE value greater than Integer.MAX_VALUE.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn < 3000000000.0"),
        "Expression(type:LITERAL, literal:<Literal boolValue:true>)");

    // Test INT column with DOUBLE value greater than Integer.MIN_VALUE.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn > -3000000000.0"),
        "Expression(type:LITERAL, literal:<Literal boolValue:true>)");

    // Test INT column with LONG value less than Integer.MIN_VALUE.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn < -3000000000"),
        "Expression(type:LITERAL, literal:<Literal boolValue:false>)");

    // Test INT column with LONG value greater than Integer.MAX_VALUE.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn > 3000000000"),
        "Expression(type:LITERAL, literal:<Literal boolValue:false>)");

    // Test INT column with LONG value greater than Integer.MAX_VALUE.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn < 3000000000"),
        "Expression(type:LITERAL, literal:<Literal boolValue:true>)");

    // Test INT column with LONG value greater than Integer.MIN_VALUE.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn > -3000000000"),
        "Expression(type:LITERAL, literal:<Literal boolValue:true>)");

    // Test INT column with LONG value less than Integer.MIN_VALUE.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn < -3000000000"),
        "Expression(type:LITERAL, literal:<Literal boolValue:false>)");

    // Test INT column with DOUBLE value that falls within INT bounds.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn < -2100000000.5"),
        "Expression(type:FUNCTION, functionCall:Function(operator:LESS_THAN, operands:[Expression(type:IDENTIFIER, "
            + "identifier:Identifier(name:intColumn)), Expression(type:LITERAL, literal:<Literal "
            + "longValue:-2100000000>)]))");

    // Test INT column with DOUBLE value that falls within INT bounds.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn < 2100000000.5"),
        "Expression(type:FUNCTION, functionCall:Function(operator:LESS_THAN_OR_EQUAL, operands:[Expression"
            + "(type:IDENTIFIER, identifier:Identifier(name:intColumn)), Expression(type:LITERAL, literal:<Literal "
            + "longValue:2100000000>)]))");

    // Test FLOAT column greater than Double.MAX_VALUE.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE floatColumn > " + Double.MAX_VALUE),
        "Expression(type:LITERAL, literal:<Literal boolValue:false>)");

    // Test FLOAT column less than Double.MAX_VALUE.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE floatColumn < " + Double.MAX_VALUE),
        "Expression(type:LITERAL, literal:<Literal boolValue:true>)");

    // Test FLOAT column greater than -Double.MAX_VALUE.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE floatColumn > " + -Double.MAX_VALUE),
        "Expression(type:LITERAL, literal:<Literal boolValue:true>)");

    // Test FLOAT column less than -Double.MAX_VALUE.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE floatColumn < " + -Double.MAX_VALUE),
        "Expression(type:LITERAL, literal:<Literal boolValue:false>)");

    // Test FLOAT column greater than Long.MAX_VALUE.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE floatColumn > " + Long.MAX_VALUE),
        "Expression(type:FUNCTION, functionCall:Function(operator:GREATER_THAN_OR_EQUAL, operands:[Expression"
            + "(type:IDENTIFIER, identifier:Identifier(name:floatColumn)), Expression(type:LITERAL, literal:<Literal "
            + "doubleValue:9.223372036854776E18>)]))");

    // Test FLOAT column less than Long.MIN_VALUE.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE floatColumn < " + Long.MIN_VALUE),
        "Expression(type:FUNCTION, functionCall:Function(operator:LESS_THAN_OR_EQUAL, operands:[Expression"
            + "(type:IDENTIFIER, identifier:Identifier(name:floatColumn)), Expression(type:LITERAL, literal:<Literal "
            + "doubleValue:-9.223372036854776E18>)]))");

    // Test FLOAT column greater than Long.MIN_VALUE.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE floatColumn > " + Long.MIN_VALUE),
        "Expression(type:FUNCTION, functionCall:Function(operator:GREATER_THAN, operands:[Expression(type:IDENTIFIER,"
            + " identifier:Identifier(name:floatColumn)), Expression(type:LITERAL, literal:<Literal doubleValue:-9"
            + ".223372036854776E18>)]))");

    // Test FLOAT column with DOUBLE value: no rewrite.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE floatColumn > -2100000000.5"),
        "Expression(type:FUNCTION, functionCall:Function(operator:GREATER_THAN, operands:[Expression"
            + "(type:IDENTIFIER, identifier:Identifier(name:floatColumn)), Expression(type:LITERAL, literal:<Literal "
            + "doubleValue:-2.1000000005E9>)]))");

    // Test FLOAT column with DOUBLE value: no rewrite.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE floatColumn < -2100000000.5"),
        "Expression(type:FUNCTION, functionCall:Function(operator:LESS_THAN, operands:[Expression(type:IDENTIFIER, "
            + "identifier:Identifier(name:floatColumn)), Expression(type:LITERAL, literal:<Literal doubleValue:"
            + "-2.1000000005E9>)]))");

    // Test FLOAT column with DOUBLE value: no rewrite.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE floatColumn <= 2100000000.5"),
        "Expression(type:FUNCTION, functionCall:Function(operator:LESS_THAN_OR_EQUAL, operands:[Expression"
            + "(type:IDENTIFIER, identifier:Identifier(name:floatColumn)), Expression(type:LITERAL, literal:<Literal "
            + "doubleValue:2.1000000005E9>)]))");

    // Test FLOAT column with DOUBLE value: no rewrite.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE floatColumn >= 2100000000.5"),
        "Expression(type:FUNCTION, functionCall:Function(operator:GREATER_THAN_OR_EQUAL, operands:[Expression("
            + "type:IDENTIFIER, identifier:Identifier(name:floatColumn)), Expression(type:LITERAL, literal:<Literal "
            + "doubleValue:2.1000000005E9>)]))");

    // Test LONG column with DOUBLE value greater than Long.MAX_VALUE.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE longColumn > 999999999999999999999999999999.9999"),
        "Expression(type:LITERAL, literal:<Literal boolValue:false>)");

    // Test LONG column with DOUBLE value greater than Long.MAX_VALUE.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE longColumn < 999999999999999999999999999999.9999"),
        "Expression(type:LITERAL, literal:<Literal boolValue:true>)");

    // Test LONG column with DOUBLE value greater than Long.MIN_VALUE.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE longColumn > -999999999999999999999999999999.9999"),
        "Expression(type:LITERAL, literal:<Literal boolValue:true>)");

    // Test LONG column with DOUBLE value that falls within LONG bounds.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE longColumn < -2100000000.5"),
        "Expression(type:FUNCTION, functionCall:Function(operator:LESS_THAN, operands:[Expression(type:IDENTIFIER, "
            + "identifier:Identifier(name:longColumn)), Expression(type:LITERAL, literal:<Literal "
            + "longValue:-2100000000>)]))");

    // Test LONG column with DOUBLE value that falls within LONG bounds.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE longColumn > -2100000000.5"),
        "Expression(type:FUNCTION, functionCall:Function(operator:GREATER_THAN_OR_EQUAL, operands:[Expression"
            + "(type:IDENTIFIER, identifier:Identifier(name:longColumn)), Expression(type:LITERAL, literal:<Literal "
            + "longValue:-2100000000>)]))");

    // Test LONG column with DOUBLE value that falls within LONG bounds.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE longColumn < 2100000000.5"),
        "Expression(type:FUNCTION, functionCall:Function(operator:LESS_THAN_OR_EQUAL, operands:[Expression"
            + "(type:IDENTIFIER, identifier:Identifier(name:longColumn)), Expression(type:LITERAL, literal:<Literal "
            + "longValue:2100000000>)]))");

    // Test LONG column with DOUBLE value that falls within LONG bounds.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE longColumn > 2100000000.5"),
        "Expression(type:FUNCTION, functionCall:Function(operator:GREATER_THAN, operands:[Expression(type:IDENTIFIER,"
            + " identifier:Identifier(name:longColumn)), Expression(type:LITERAL, literal:<Literal "
            + "longValue:2100000000>)]))");

    // Test DOUBLE column greater than Long.MAX_VALUE.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE doubleColumn > " + Long.MAX_VALUE),
        "Expression(type:FUNCTION, functionCall:Function(operator:GREATER_THAN_OR_EQUAL, operands:[Expression"
            + "(type:IDENTIFIER, identifier:Identifier(name:doubleColumn)), Expression(type:LITERAL, literal:<Literal"
            + " doubleValue:9.223372036854776E18>)]))");

    // Test DOUBLE column less than Long.MIN_VALUE.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE doubleColumn < " + Long.MIN_VALUE),
        "Expression(type:FUNCTION, functionCall:Function(operator:LESS_THAN_OR_EQUAL, operands:[Expression"
            + "(type:IDENTIFIER, identifier:Identifier(name:doubleColumn)), Expression(type:LITERAL, literal:<Literal"
            + " doubleValue:-9.223372036854776E18>)]))");

    // Test DOUBLE column greater than Long.MIN_VALUE.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE doubleColumn > " + Long.MIN_VALUE),
        "Expression(type:FUNCTION, functionCall:Function(operator:GREATER_THAN, operands:[Expression(type:IDENTIFIER,"
            + " identifier:Identifier(name:doubleColumn)), Expression(type:LITERAL, literal:<Literal doubleValue:-9"
            + ".223372036854776E18>)]))");
  }

  @Test
  public void testBetweenRewrites() {
    // Test LONG literal with INT column.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn BETWEEN 3000000000 AND 4000000000"),
        "Expression(type:LITERAL, literal:<Literal boolValue:false>)");

    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn BETWEEN -4000000000 AND -3000000000"),
        "Expression(type:LITERAL, literal:<Literal boolValue:false>)");

    // No rewrite
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn BETWEEN -2000000000 AND 2000000000"),
        "Expression(type:FUNCTION, functionCall:Function(operator:BETWEEN, operands:[Expression(type:IDENTIFIER, "
            + "identifier:Identifier(name:intColumn)), Expression(type:LITERAL, literal:<Literal "
            + "intValue:-2000000000>), Expression(type:LITERAL, literal:<Literal intValue:2000000000>)]))");

    // Test INT column with DOUBLE lower bound greater than Integer.MAX_VALUE.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn BETWEEN 3000000000.0 AND 4000000000.0"),
        "Expression(type:LITERAL, literal:<Literal boolValue:false>)");
    // Test INT column with DOUBLE upper bound lesser than Integer.MIN_VALUE.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn BETWEEN -4000000000.0 AND -3000000000.0"),
        "Expression(type:LITERAL, literal:<Literal boolValue:false>)");
    // Test INT column with LONG lower bound lesser than Integer.MIN_VALUE.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn BETWEEN -4000000000 AND 0"),
        "Expression(type:FUNCTION, functionCall:Function(operator:BETWEEN, operands:[Expression(type:IDENTIFIER, "
            + "identifier:Identifier(name:intColumn)), Expression(type:LITERAL, literal:<Literal "
            + "intValue:-2147483648>), Expression(type:LITERAL, literal:<Literal intValue:0>)]))");
    // Test INT column with LONG upper bound greater than Integer.MAX_VALUE.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn BETWEEN 0 AND 4000000000"),
        "Expression(type:FUNCTION, functionCall:Function(operator:BETWEEN, operands:[Expression(type:IDENTIFIER, "
            + "identifier:Identifier(name:intColumn)), Expression(type:LITERAL, literal:<Literal "
            + "intValue:0>), Expression(type:LITERAL, literal:<Literal intValue:2147483647>)]))");

    // Test LONG column with DOUBLE lower bound greater than Long.MAX_VALUE.
    Assert.assertEquals(
        rewrite("SELECT * FROM testTable WHERE longColumn BETWEEN 9323372036854775808.0 AND 9323372036854775809.0"),
        "Expression(type:LITERAL, literal:<Literal boolValue:false>)");
    // Test LONG column with DOUBLE upper bound lesser than Long.MIN_VALUE.
    Assert.assertEquals(
        rewrite("SELECT * FROM testTable WHERE longColumn BETWEEN -9323372036854775809.0 AND -9323372036854775808.0"),
        "Expression(type:LITERAL, literal:<Literal boolValue:false>)");
    // Test LONG column with DOUBLE lower bound lesser than Long.MIN_VALUE.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE longColumn BETWEEN -9323372036854775809.0 AND 0"),
        "Expression(type:FUNCTION, functionCall:Function(operator:BETWEEN, operands:[Expression(type:IDENTIFIER, "
            + "identifier:Identifier(name:longColumn)), Expression(type:LITERAL, literal:<Literal "
            + "longValue:-9223372036854775808>), Expression(type:LITERAL, literal:<Literal intValue:0>)]))");
    // Test LONG column with DOUBLE upper bound greater than Long.MAX_VALUE.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE longColumn BETWEEN 0 AND 9323372036854775808.0"),
        "Expression(type:FUNCTION, functionCall:Function(operator:BETWEEN, operands:[Expression(type:IDENTIFIER, "
            + "identifier:Identifier(name:longColumn)), Expression(type:LITERAL, literal:<Literal intValue:0>), "
            + "Expression(type:LITERAL, literal:<Literal longValue:9223372036854775807>)]))");

    // Test DOUBLE literal rewrite for INT and LONG columns.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn BETWEEN 2.5 AND 7.5"),
        "Expression(type:FUNCTION, functionCall:Function(operator:BETWEEN, operands:[Expression(type:IDENTIFIER, "
            + "identifier:Identifier(name:intColumn)), Expression(type:LITERAL, literal:<Literal intValue:3>), "
            + "Expression(type:LITERAL, literal:<Literal intValue:7>)]))");

    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE longColumn BETWEEN 2.1 AND 7.9"),
        "Expression(type:FUNCTION, functionCall:Function(operator:BETWEEN, operands:[Expression(type:IDENTIFIER, "
            + "identifier:Identifier(name:longColumn)), Expression(type:LITERAL, literal:<Literal longValue:3>), "
            + "Expression(type:LITERAL, literal:<Literal longValue:7>)]))");

    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn BETWEEN -5.0 AND -3.5"),
        "Expression(type:FUNCTION, functionCall:Function(operator:BETWEEN, operands:[Expression(type:IDENTIFIER, "
            + "identifier:Identifier(name:intColumn)), Expression(type:LITERAL, literal:<Literal intValue:-5>), "
            + "Expression(type:LITERAL, literal:<Literal intValue:-4>)]))");
  }

  @Test
  public void testNull() {
    // Test column IS NOT NULL.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn IS NOT NULL"),
        "Expression(type:FUNCTION, functionCall:Function(operator:IS_NOT_NULL, operands:[Expression(type:IDENTIFIER, "
            + "identifier:Identifier(name:intColumn))]))");

    // Test column IS NULL.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn IS NULL"),
        "Expression(type:FUNCTION, functionCall:Function(operator:IS_NULL, operands:[Expression(type:IDENTIFIER, "
            + "identifier:Identifier(name:intColumn))]))");
  }

  @Test
  public void testAndRewrites() {
    // Test and with all true operands
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn != 5.5 AND longColumn != 6.4"),
        "Expression(type:LITERAL, literal:<Literal boolValue:true>)");

    // Test and with all false operands
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn = 5.5 AND longColumn = 6.4"),
        "Expression(type:LITERAL, literal:<Literal boolValue:false>)");

    // Test and with one false operand
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn = 5.5 AND longColumn != 6.4"),
        "Expression(type:LITERAL, literal:<Literal boolValue:false>)");

    // Test or with all true operands
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn != 5.5 OR longColumn != 6.4"),
        "Expression(type:LITERAL, literal:<Literal boolValue:true>)");

    // Test int column with exclusive valid double value.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn > 5.0 AND intColumn < 10.0"),
        "Expression(type:FUNCTION, functionCall:Function(operator:RANGE, operands:[Expression(type:IDENTIFIER, "
            + "identifier:Identifier(name:intColumn)), Expression(type:LITERAL, literal:<Literal stringValue:"
            + "(5\u000010)>)]))");

    // Test int column with inclusive valid double value.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn >= 5.0 AND intColumn <= 10.0"),
        "Expression(type:FUNCTION, functionCall:Function(operator:RANGE, operands:[Expression(type:IDENTIFIER, "
            + "identifier:Identifier(name:intColumn)), Expression(type:LITERAL, literal:<Literal "
            + "stringValue:[5\u000010]>)]))");
  }

  @Test
  public void testOrRewrites() {
    // Test or with all false operands
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn = 5.5 OR longColumn = 6.4"),
        "Expression(type:LITERAL, literal:<Literal boolValue:false>)");

    // Test or with one false operand.
    Assert.assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn != 5.5 OR longColumn = 6.4"),
        "Expression(type:LITERAL, literal:<Literal boolValue:true>)");
  }

  @Test
  public void testInRewrites() {
    // Each value is rewritten like the literal of "intColumn = value": 5.0 is rewritten to 5, while 7.5 and 3000000000
    // are removed because INT values can not match them.
    assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn IN (5.0, 6, 7.5, 3000000000)"),
        predicate("IN", "intColumn", "longValue:5", "intValue:6"));
    assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn IN (5.0, 6.0, -1.0)"),
        predicate("IN", "intColumn", "longValue:5", "longValue:6", "longValue:-1"));
    assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn IN (2147483647, 2147483648)"),
        predicate("EQUALS", "intColumn", "intValue:2147483647"));

    // IN with a single value left is rewritten to EQUALS
    assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn IN (5.0, 7.5)"),
        predicate("EQUALS", "intColumn", "longValue:5"));

    // Values that are equal after the rewrite are de-duplicated
    assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn IN (5, 5.0, 6)"),
        predicate("IN", "intColumn", "intValue:5", "intValue:6"));
    assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn IN (5, 5.0)"),
        predicate("EQUALS", "intColumn", "intValue:5"));
    assertEquals(rewrite("SELECT * FROM testTable WHERE longColumn IN (5, 5.0)"),
        predicate("EQUALS", "longColumn", "intValue:5"));

    // IN without any value left is rewritten to false
    assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn IN (5.5, 3000000000)"),
        "Expression(type:LITERAL, literal:<Literal boolValue:false>)");
    assertEquals(rewrite("SELECT * FROM testTable WHERE longColumn IN (5.5, 1E20)"),
        "Expression(type:LITERAL, literal:<Literal boolValue:false>)");

    // Other column types
    assertEquals(rewrite("SELECT * FROM testTable WHERE longColumn IN (5.0, 5.5, 6, 3000000000)"),
        predicate("IN", "longColumn", "longValue:5", "intValue:6", "longValue:3000000000"));
    assertEquals(rewrite("SELECT * FROM testTable WHERE floatColumn IN (5, 0.5, " + Long.MAX_VALUE + ")"),
        predicate("IN", "floatColumn", "intValue:5", "doubleValue:0.5"));
    assertEquals(rewrite("SELECT * FROM testTable WHERE doubleColumn IN (1.5, " + Long.MAX_VALUE + ")"),
        predicate("EQUALS", "doubleColumn", "doubleValue:1.5"));

    // Nothing to rewrite
    assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn IN (5, 6)"),
        predicate("IN", "intColumn", "intValue:5", "intValue:6"));
    assertEquals(rewrite("SELECT * FROM testTable WHERE floatColumn IN (0.1, 0.2)"),
        predicate("IN", "floatColumn", "doubleValue:0.1", "doubleValue:0.2"));
    assertEquals(rewrite("SELECT * FROM testTable WHERE stringColumn IN ('5.0', '5.5')"),
        predicate("IN", "stringColumn", "stringValue:5.0", "stringValue:5.5"));
    assertEquals(rewrite("SELECT * FROM testTable WHERE mvIntColumn IN (5.0, 5.5)"),
        predicate("IN", "mvIntColumn", "doubleValue:5.0", "doubleValue:5.5"));
  }

  @Test
  public void testNotInRewrites() {
    assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn NOT IN (5.0, 6, 7.5, 3000000000)"),
        predicate("NOT_IN", "intColumn", "longValue:5", "intValue:6"));

    // NOT IN with a single value left is rewritten to NOT_EQUALS
    assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn NOT IN (5.0, 7.5)"),
        predicate("NOT_EQUALS", "intColumn", "longValue:5"));
    assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn NOT IN (5, 5.0)"),
        predicate("NOT_EQUALS", "intColumn", "intValue:5"));

    // NOT IN without any value left is rewritten to true, like "intColumn != 5.5"
    assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn NOT IN (5.5, 3000000000)"),
        "Expression(type:LITERAL, literal:<Literal boolValue:true>)");

    assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn NOT IN (5, 6)"),
        predicate("NOT_IN", "intColumn", "intValue:5", "intValue:6"));
  }

  @Test
  public void testInWithOtherPredicates() {
    // EQUALS predicates merged into IN by MergeEqInFilterOptimizer
    assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn = 5.0 OR intColumn = 5.5"),
        predicate("EQUALS", "intColumn", "longValue:5"));
    assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn = 5.5 OR intColumn = 6.5"),
        "Expression(type:LITERAL, literal:<Literal boolValue:false>)");
    Expression filter = rewriteToExpression("SELECT * FROM testTable WHERE intColumn = 5 OR intColumn = 5.0");
    assertEquals(filter.getFunctionCall().getOperator(), "EQUALS");
    assertEquals(RequestUtils.getLiteralString(filter.getFunctionCall().getOperands().get(1)), "5");

    assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn IN (5.5, 6.5) AND stringColumn = 'a'"),
        "Expression(type:LITERAL, literal:<Literal boolValue:false>)");
    assertEquals(rewrite("SELECT * FROM testTable WHERE intColumn NOT IN (5.5, 6.5) AND stringColumn = 'a'"),
        "Expression(type:FUNCTION, functionCall:Function(operator:AND, operands:["
            + predicate("EQUALS", "stringColumn", "stringValue:a") + "]))");
    assertEquals(rewrite("SELECT * FROM testTable WHERE NOT intColumn IN (5.5, 6.5)"),
        "Expression(type:LITERAL, literal:<Literal boolValue:true>)");

    // CAST on the left-hand side
    filter = rewriteToExpression("SELECT * FROM testTable WHERE CAST(stringColumn AS INT) IN (5.0, 5.5)");
    assertEquals(filter.getFunctionCall().getOperator(), "EQUALS");
    assertEquals(filter.getFunctionCall().getOperands().get(0).getFunctionCall().getOperator().toLowerCase(), "cast");
    assertEquals(filter.getFunctionCall().getOperands().get(1).toString(),
        "Expression(type:LITERAL, literal:<Literal longValue:5>)");

    // Cast types that are not data type names are not rewritten
    filter = rewriteToExpression("SELECT * FROM testTable WHERE CAST(doubleColumn AS DECIMAL) IN (1.5, 2.5)");
    assertEquals(filter.getFunctionCall().getOperator(), "IN");
    assertEquals(filter.getFunctionCall().getOperands().size(), 3);
    filter = rewriteToExpression("SELECT * FROM testTable WHERE CAST(doubleColumn AS DECIMAL) = 1.5");
    assertEquals(filter.getFunctionCall().getOperator(), "EQUALS");

    // The parser rejects NULL values, but a NULL built by hand is kept as is
    Expression notIn = RequestUtils.getFunctionExpression(FilterKind.NOT_IN.name(),
        RequestUtils.getIdentifierExpression("intColumn"), RequestUtils.getLiteralExpression(5.0),
        RequestUtils.getNullLiteralExpression(), RequestUtils.getLiteralExpression(7.5));
    filter = new NumericalFilterOptimizer().optimize(notIn, SCHEMA);
    assertEquals(filter.getFunctionCall().getOperator(), "NOT_IN");
    List<Expression> operands = filter.getFunctionCall().getOperands();
    assertEquals(operands.size(), 3);
    assertEquals(operands.get(1).toString(), "Expression(type:LITERAL, literal:<Literal longValue:5>)");
    assertEquals(operands.get(2).getLiteral().getSetField(), Literal._Fields.NULL_VALUE);
  }

  /// Returns the string of a filter predicate on `column` with the given literal values (e.g. "intValue:5").
  private static String predicate(String operator, String column, String... literals) {
    StringBuilder stringBuilder = new StringBuilder("Expression(type:FUNCTION, functionCall:Function(operator:")
        .append(operator).append(", operands:[Expression(type:IDENTIFIER, identifier:Identifier(name:")
        .append(column).append("))");
    for (String literal : literals) {
      stringBuilder.append(", Expression(type:LITERAL, literal:<Literal ").append(literal).append(">)");
    }
    return stringBuilder.append("]))").toString();
  }

  private static Expression rewriteToExpression(String query) {
    PinotQuery pinotQuery = CalciteSqlParser.compileToPinotQuery(query);
    OPTIMIZER.optimize(pinotQuery, SCHEMA);
    return pinotQuery.getFilterExpression();
  }

  private static String rewrite(String query) {
    return rewriteToExpression(query).toString();
  }
}
