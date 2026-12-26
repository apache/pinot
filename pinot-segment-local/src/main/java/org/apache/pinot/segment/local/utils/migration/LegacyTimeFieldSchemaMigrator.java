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
package org.apache.pinot.segment.local.utils.migration;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.common.base.Preconditions;
import java.io.IOException;
import java.util.List;
import org.apache.pinot.common.evaluator.FunctionEvaluatorFactory;
import org.apache.pinot.spi.config.migration.SchemaMigrator;
import org.apache.pinot.spi.data.DateTimeFieldSpec;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.TimeFieldSpec;
import org.apache.pinot.spi.data.TimeGranularitySpec;
import org.apache.pinot.spi.utils.JsonUtils;


/// Replaces legacy TIME fields with equivalent DATE_TIME fields, retaining their common field attributes.
/// Converts identity mappings and fields with explicit transforms. Implicit conversions retain their legacy evaluator.
/// This stateless migrator is safe to invoke concurrently on distinct schema copies.
// Legacy TIME and transform APIs are intentionally read to migrate existing stored schemas.
@SuppressWarnings("deprecation")
public class LegacyTimeFieldSchemaMigrator implements SchemaMigrator {
  @Override
  public int fromVersion() {
    return 0;
  }

  @Override
  public Schema migrate(Schema input) {
    TimeFieldSpec timeFieldSpec = input.getTimeFieldSpec();
    if (timeFieldSpec == null) {
      return input;
    }
    TimeGranularitySpec incoming = timeFieldSpec.getIncomingGranularitySpec();
    TimeGranularitySpec outgoing = timeFieldSpec.getOutgoingGranularitySpec();
    String transform = timeFieldSpec.getTransformFunction();
    boolean hasExplicitTransform = transform != null && !transform.isEmpty();
    // TimeSpecFunctionEvaluator validates the first timestamp and converts the result to the outgoing Java type
    // before dependent transforms run. A generated scalar expression does not preserve these semantics.
    Preconditions.checkState(hasExplicitTransform || incoming.equals(outgoing),
        "Cannot automatically replace the legacy time evaluator for field: %s", timeFieldSpec.getName());
    DateTimeFieldSpec converted = Schema.convertToDateTimeFieldSpec(timeFieldSpec);
    // Identity TIME fields have no evaluator. DATE_TIME fields with a legacy Avro map-key/value suffix may have one.
    Preconditions.checkState(hasExplicitTransform || FunctionEvaluatorFactory.getExpressionEvaluator(converted) == null,
        "DATE_TIME would introduce an implicit transform for field: %s", timeFieldSpec.getName());
    // Preserve all common attributes, including column identity and nullability, which the conversion helper
    // predates. Replace only the TIME representation and the converted format/granularity/transform.
    ObjectNode attributes = (ObjectNode) JsonUtils.objectToJsonNode(timeFieldSpec);
    attributes.remove(List.of("incomingGranularitySpec", "outgoingGranularitySpec", "name", "dataType", "fieldType",
        "transformFunction"));
    ObjectNode field = converted.toJsonObject();
    field.setAll(attributes);
    try {
      converted = JsonUtils.jsonNodeToObject(field, DateTimeFieldSpec.class);
    } catch (IOException e) {
      throw new IllegalArgumentException("Cannot convert legacy time field: " + timeFieldSpec.getName(), e);
    }
    input.removeField(timeFieldSpec.getName());
    input.addField(converted);
    return input;
  }
}
