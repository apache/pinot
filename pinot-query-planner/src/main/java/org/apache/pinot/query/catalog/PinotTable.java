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
package org.apache.pinot.query.catalog;

import java.util.ArrayList;
import java.util.List;
import javax.annotation.Nullable;
import org.apache.calcite.DataContext;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelVisitor;
import org.apache.calcite.rel.core.Aggregate;
import org.apache.calcite.rel.core.AggregateCall;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.schema.ScannableTable;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.pinot.common.catalog.QueryNameRecordType;
import org.apache.pinot.common.config.provider.ColumnNameResolver;
import org.apache.pinot.common.utils.request.RequestUtils;
import org.apache.pinot.query.type.TypeFactory;
import org.apache.pinot.query.validate.Validator;
import org.apache.pinot.segment.spi.AggregationFunctionType;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.exception.BadQueryRequestException;


/// Wrapper for pinot internal info for a table.
///
/// This construct is used to connect a Pinot table to Apache Calcite's relational planner by providing a
/// [RelDataType] of the table to the planner.
///
/// When the schema resolves aliases (see [org.apache.pinot.spi.data.ColumnNameMode]), the row type is a
/// [QueryNameRecordType]: its fields are named after display names, so the names of a table scan's fields are not
/// always the physical column names servers read. Use [#getPhysicalColumnNames] for those.
public class PinotTable extends AbstractTable implements ScannableTable {
  private Schema _schema;
  private boolean _excludeVirtualColumns = false;
  @Nullable
  private final ColumnNameResolver _columnNameResolver;

  public PinotTable(Schema schema) {
    this(schema, false);
  }

  /// Constructor with option to exclude virtual columns.
  /// This is typically used for NATURAL JOIN operations where virtual columns
  /// should not participate in join condition matching.
  public PinotTable(Schema schema, boolean excludeVirtualColumns) {
    this(schema, excludeVirtualColumns, null);
  }

  /// @param columnNameResolver the resolver of the table's query names, or `null` to use the physical column names
  public PinotTable(Schema schema, boolean excludeVirtualColumns, @Nullable ColumnNameResolver columnNameResolver) {
    _schema = schema;
    _excludeVirtualColumns = excludeVirtualColumns;
    _columnNameResolver =
        columnNameResolver != null && columnNameResolver.getColumnNameMode().usesAliases() ? columnNameResolver : null;
  }

  /// Returns the physical column names of the fields of the given table scan, in field order.
  public static List<String> getPhysicalColumnNames(TableScan tableScan) {
    RelDataType rowType = tableScan.getRowType();
    List<String> fieldNames = rowType.getFieldNames();
    if (!(rowType instanceof QueryNameRecordType)) {
      return fieldNames;
    }
    QueryNameRecordType queryNameRowType = (QueryNameRecordType) rowType;
    List<String> physicalColumnNames = new ArrayList<>(fieldNames.size());
    for (String fieldName : fieldNames) {
      physicalColumnNames.add(queryNameRowType.getPhysicalColumnName(fieldName));
    }
    return physicalColumnNames;
  }

  /// Rejects an aggregation that reads column names out of a string literal over a table whose schema resolves
  /// aliases. Servers compile the filter arguments of `DISTINCTCOUNTTHETASKETCH` and `DISTINCTCOUNTRAWTHETASKETCH`,
  /// which are SQL predicates, against physical column names, so they would read the columns by the names their
  /// aliases replace, which is the other column when aliases swap two names.
  ///
  /// @throws BadQueryRequestException if the plan has such an aggregation over such a table
  // TODO: support them by rewriting those literals
  public static void rejectFunctionsWithColumnNamesInLiterals(RelNode root) {
    new RelVisitor() {
      @Override
      public void visit(RelNode node, int ordinal, @Nullable RelNode parent) {
        if (node instanceof Aggregate) {
          for (AggregateCall aggregateCall : ((Aggregate) node).getAggCallList()) {
            String functionName = getFunctionWithColumnNamesInLiterals(aggregateCall.getAggregation().getName());
            QueryNameRecordType rowType =
                functionName != null ? findQueryNameRowType(((Aggregate) node).getInput()) : null;
            if (rowType != null) {
              throw new BadQueryRequestException(
                  functionName + " is not supported on table: " + rowType.getTableName() + " with column name mode: "
                      + rowType.getColumnNameMode());
            }
          }
        }
        super.visit(node, ordinal, parent);
      }
    }.go(root);
  }

  @Nullable
  private static String getFunctionWithColumnNamesInLiterals(String functionName) {
    String canonicalName = RequestUtils.canonicalizeFunctionName(functionName);
    for (AggregationFunctionType functionType : List.of(AggregationFunctionType.DISTINCTCOUNTTHETASKETCH,
        AggregationFunctionType.DISTINCTCOUNTRAWTHETASKETCH)) {
      if (canonicalName.equals(RequestUtils.canonicalizeFunctionName(functionType.getName()))) {
        return functionType.name();
      }
    }
    return null;
  }

  /// Returns the row type of a table scan under the given node whose schema resolves aliases, or `null` if none
  @Nullable
  private static QueryNameRecordType findQueryNameRowType(RelNode node) {
    if (node instanceof TableScan && node.getRowType() instanceof QueryNameRecordType) {
      return (QueryNameRecordType) node.getRowType();
    }
    for (RelNode input : node.getInputs()) {
      QueryNameRecordType rowType = findQueryNameRowType(input);
      if (rowType != null) {
        return rowType;
      }
    }
    return null;
  }

  @Override
  public RelDataType getRowType(RelDataTypeFactory relDataTypeFactory) {
    TypeFactory typeFactory;
    if (relDataTypeFactory instanceof TypeFactory) {
      typeFactory = (TypeFactory) relDataTypeFactory;
    } else { // this can happen when using Frameworks.withPrepare, which wraps our factory in a JavaTypeFactoryImpl
      typeFactory = TypeFactory.INSTANCE;
    }

    if (_columnNameResolver != null) {
      return typeFactory.createRelDataTypeFromSchema(_schema, _columnNameResolver,
          _excludeVirtualColumns ? Validator::isVirtualColumn : column -> false);
    }
    if (_excludeVirtualColumns) {
      return typeFactory.createRelDataTypeFromSchema(_schema, Validator::isVirtualColumn);
    } else {
      return typeFactory.createRelDataTypeFromSchema(_schema);
    }
  }

  @Nullable
  public FieldSpec getFieldSpec(String column) {
    return _schema.getFieldSpecFor(column);
  }

  @Override
  public boolean isRolledUp(String s) {
    return false;
  }

  @Override
  public Enumerable<Object[]> scan(DataContext dataContext) {
    return null;
  }
}
