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
package org.apache.pinot.query.runtime.queries;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.annotation.Nullable;
import org.apache.pinot.query.QueryEnvironment;
import org.apache.pinot.query.service.dispatch.QueryDispatcher;
import org.apache.pinot.spi.data.ColumnNameMode;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.testng.SkipException;


/// Runs the queries of [ResourceBasedQueriesTest] on tables whose column names exist only as aliases.
///
/// Every column `c` of a test case is stored as the physical column `p_c`, in [ColumnNameMode#ALIASES_OVERRIDE], with
/// the aliases `q_c` and `c`. So `q_c` is the display name of the column, and `c`, the name the queries use, is a
/// query name that is neither the physical name nor the display name. Results are compared by position, so the queries
/// and their expected results stay as they are, and H2 keeps the schema and rows of the test case.
///
/// The prefixes keep `SELECT *` in the column order of the test case: a plain row type lists columns sorted by their
/// physical names, and the row type of a table resolving aliases sorts them by their display names.
///
/// The `partition_key` table hint takes a physical column name, so the queries get it with the physical prefix. A query
/// that alias modes reject on purpose is skipped, with the reason.
public class AliasedResourceBasedQueriesTest extends ResourceBasedQueriesTest {
  private static final String PHYSICAL_PREFIX = "p_";
  private static final String DISPLAY_PREFIX = "q_";
  private static final Pattern PARTITION_KEY_PATTERN =
      Pattern.compile("(partition_key\\s*=\\s*')([^']*)(')", Pattern.CASE_INSENSITIVE);
  /// Messages of the rejections of queries on tables resolving aliases
  private static final List<String> REJECTION_MESSAGES = List.of("THETASKETCH is not supported on table: ",
      "is not supported on a table whose schema resolves aliases");
  /// A server reports lookup join errors with the physical column names, the only names it knows, so the test reads
  /// them without the physical prefix
  private static final Pattern PHYSICAL_NAMES_IN_LOOKUP_JOIN_ERROR =
      Pattern.compile("Lookup join on dimension table: .*\\[" + PHYSICAL_PREFIX, Pattern.DOTALL);

  @Override
  protected QueryEnvironment.QueryPlannerResult planQuery(String sql) {
    return super.planQuery(toPhysicalPartitionKey(sql));
  }

  @Override
  protected QueryDispatcher.QueryResult queryRunner(String sql, boolean trace,
      Map<String, String> extraRequestMetadata) {
    QueryDispatcher.QueryResult result;
    try {
      result = super.queryRunner(toPhysicalPartitionKey(sql), trace, extraRequestMetadata);
    } catch (RuntimeException e) {
      skipIfRejected(e.getMessage());
      throw e;
    }
    if (result.getProcessingException() != null) {
      String message = result.getProcessingException().getMessage();
      skipIfRejected(message);
      if (message != null && PHYSICAL_NAMES_IN_LOOKUP_JOIN_ERROR.matcher(message).find()) {
        // The test case expects the error with the names of the test case
        throw new RuntimeException(message.replaceAll("\\b" + PHYSICAL_PREFIX, ""));
      }
    }
    return result;
  }

  private static String toPhysicalPartitionKey(String sql) {
    Matcher matcher = PARTITION_KEY_PATTERN.matcher(sql);
    StringBuilder physicalSql = new StringBuilder();
    while (matcher.find()) {
      matcher.appendReplacement(physicalSql, Matcher.quoteReplacement(
          matcher.group(1) + PHYSICAL_PREFIX + matcher.group(2) + matcher.group(3)));
    }
    matcher.appendTail(physicalSql);
    return physicalSql.toString();
  }

  private static void skipIfRejected(@Nullable String message) {
    if (message != null) {
      for (String rejectionMessage : REJECTION_MESSAGES) {
        if (message.contains(rejectionMessage)) {
          throw new SkipException("Rejected on tables resolving aliases: " + message);
        }
      }
    }
  }

  @Override
  protected Schema toPinotSchema(Schema schema) {
    Schema copy;
    try {
      copy = Schema.fromString(schema.toSingleLineJsonString());
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
    Schema pinotSchema = new Schema();
    pinotSchema.setSchemaName(schema.getSchemaName());
    pinotSchema.setEnableColumnBasedNullHandling(schema.isEnableColumnBasedNullHandling());
    pinotSchema.setColumnNameMode(ColumnNameMode.ALIASES_OVERRIDE);
    for (FieldSpec fieldSpec : copy.getAllFieldSpecs()) {
      String columnName = fieldSpec.getName();
      fieldSpec.setName(toPhysicalColumnName(columnName));
      fieldSpec.setAliases(List.of(DISPLAY_PREFIX + columnName, columnName));
      pinotSchema.addField(fieldSpec);
    }
    List<String> primaryKeyColumns = schema.getPrimaryKeyColumns();
    if (primaryKeyColumns != null && !primaryKeyColumns.isEmpty()) {
      List<String> physicalPrimaryKeyColumns = new ArrayList<>(primaryKeyColumns.size());
      for (String primaryKeyColumn : primaryKeyColumns) {
        physicalPrimaryKeyColumns.add(toPhysicalColumnName(primaryKeyColumn));
      }
      pinotSchema.setPrimaryKeyColumns(physicalPrimaryKeyColumns);
    }
    return pinotSchema;
  }

  @Override
  protected String toPhysicalColumnName(String columnName) {
    return PHYSICAL_PREFIX + columnName;
  }

  @Override
  protected GenericRow toPinotRow(GenericRow row) {
    if (row == SEGMENT_BREAKER_ROW) {
      return row;
    }
    GenericRow pinotRow = new GenericRow();
    for (Map.Entry<String, Object> entry : row.getFieldToValueMap().entrySet()) {
      pinotRow.putValue(toPhysicalColumnName(entry.getKey()), entry.getValue());
    }
    for (String nullField : row.getNullValueFields()) {
      pinotRow.addNullValueField(toPhysicalColumnName(nullField));
    }
    return pinotRow;
  }

  @Override
  protected GenericRow toH2Row(GenericRow row) {
    GenericRow h2Row = new GenericRow();
    for (Map.Entry<String, Object> entry : row.getFieldToValueMap().entrySet()) {
      h2Row.putValue(entry.getKey().substring(PHYSICAL_PREFIX.length()), entry.getValue());
    }
    for (String nullField : row.getNullValueFields()) {
      h2Row.addNullValueField(nullField.substring(PHYSICAL_PREFIX.length()));
    }
    return h2Row;
  }
}
